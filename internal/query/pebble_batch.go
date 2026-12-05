package query

import (
	"fmt"
	"math"
	"time"

	"github.com/byPixelTV/flamedb/internal/aggregates"
	"github.com/byPixelTV/flamedb/internal/storage"
	"github.com/cockroachdb/pebble/v2"
)

// executeWriteBatch commits events, score indexes and replica receipts together.
// One durable WAL commit replaces one synchronous commit per leaderboard event.
// All score stripes remain locked through that commit, including concurrent SETs.
func (e *Executor) executeWriteBatch(queries []*Query) (*BatchResult, error) {
	timing := &PebbleBatchTiming{}
	r := &BatchResult{OK: true, PebbleTiming: timing}
	failed := make(map[int]bool)
	fail := func(i int, err error) {
		if failed[i] {
			return
		}
		failed[i] = true
		r.Failed++
		r.Errors = append(r.Errors, BatchItemError{Index: i, Error: err.Error()})
	}
	type scoreKey struct{ metric, entity string }
	boards := make([]map[string]string, len(queries))
	targets := map[string]map[string]struct{}{}
	locks := []string{}
	valid := []int{}
	for i, q := range queries {
		if q == nil || q.Type != QueryTypeWrite {
			fail(i, fmt.Errorf("batch only supports WRITE"))
			continue
		}
		if math.IsNaN(q.Value) || math.IsInf(q.Value, 0) || q.Timestamp < 0 {
			fail(i, fmt.Errorf("invalid write value or timestamp"))
			continue
		}
		if q.Timestamp == 0 {
			q.Timestamp = e.nextTimestamp()
		}
		boards[i] = make(map[string]string, len(q.LBEntities)+1)
		if q.UpdateLB {
			boards[i][""] = q.LBEntityID
		}
		for board, entity := range q.LBEntities {
			boards[i][board] = entity
		}
		for board, entity := range boards[i] {
			metric := aggregates.BoardMetric(q.Metric, board)
			locks = append(locks, metric+":"+entity)
			if targets[metric] == nil {
				targets[metric] = map[string]struct{}{}
			}
			targets[metric][entity] = struct{}{}
		}
		if len(boards[i]) == 0 {
			locks = append(locks, q.Metric+":")
		}
		if q.IsReplica && q.OperationID != "" {
			locks = append(locks, "repl-applied:"+q.OperationID)
		}
		valid = append(valid, i)
	}
	if len(valid) == 0 {
		r.OK = r.Failed == 0
		return r, nil
	}
	accepted := []int{}
	committed := []storage.Event{}
	var mutation aggregates.MutationTiming
	var lookup aggregates.LookupStats
	err := e.lb.AtomicMutationManyTimed(locks, func(batch *pebble.Batch) error {
		reader := e.lb.NewLockedBatchLookup(targets, &lookup)
		type scoreState struct {
			initial, current float64
			changed          bool
			history          aggregates.ScoreHistory
		}
		scores := map[scoreKey]scoreState{}
		for _, i := range valid {
			q := queries[i]
			receipt := []byte("repl-applied:" + q.OperationID)
			if q.IsReplica && q.OperationID != "" {
				_, closer, err := batch.Get(receipt)
				if err == nil {
					closer.Close()
					accepted = append(accepted, i)
					continue
				}
				if err != pebble.ErrNotFound {
					return err
				}
			}
			// Validate every board before staging any part of this event. An
			// overflowing board fails only its item, with no partial named scores.
			next := make(map[scoreKey]float64, len(boards[i]))
			event := newWriteEvent(q, len(boards[i]))
			for board, entity := range boards[i] {
				key := scoreKey{aggregates.BoardMetric(q.Metric, board), entity}
				state, ok := scores[key]
				if !ok {
					reading := time.Now()
					current, err := reader.Get(key.metric, key.entity)
					timing.ScoreRead += time.Since(reading)
					if err != nil {
						return err
					}
					history, err := e.lb.HistoryForWrite(key.metric, key.entity, current)
					if err != nil {
						return err
					}
					state = scoreState{initial: current, current: current, history: history}
					scores[key] = state
				}
				value := state.current + q.Value
				if math.IsNaN(value) || math.IsInf(value, 0) {
					fail(i, fmt.Errorf("leaderboard value must be finite"))
					break
				}
				if state.history.Count == math.MaxUint64 {
					fail(i, fmt.Errorf("leaderboard contribution count overflow"))
					break
				}
				if value == 0 {
					value = 0
				}
				next[key] = value
				event.Leaderboard.Targets[board] = storage.LeaderboardTarget{Entity: entity, Generation: state.history.Generation}
			}
			if failed[i] {
				continue
			}
			staging := time.Now()
			err := e.store.StageEvent(batch, event)
			timing.EventStage += time.Since(staging)
			if err != nil {
				return err
			}
			for key, value := range next {
				state := scores[key]
				state.current, state.changed = value, true
				state.history.Count++
				scores[key] = state
			}
			if q.IsReplica && q.OperationID != "" {
				if err := batch.Set(receipt, []byte{1}, nil); err != nil {
					return err
				}
			}
			accepted = append(accepted, i)
			committed = append(committed, event)
		}
		// Scores are invisible until the shared commit. Keep validation and
		// floating-point addition in input order, but write each final score
		// once instead of writing and deleting every intermediate sort key.
		for key, state := range scores {
			if !state.changed {
				continue
			}
			if err := e.lb.StageValueFromCurrent(batch, key.metric, key.entity, state.initial, state.current, false); err != nil {
				return err
			}
			if err := e.lb.StageHistory(batch, key.metric, key.entity, state.history); err != nil {
				return err
			}
		}
		return nil
	}, &mutation)
	timing.EntityLock, timing.Stage, timing.Commit = mutation.LockWait, mutation.Stage, mutation.Commit
	timing.LegacyScans, timing.LegacyEntries = lookup.LegacyScans, lookup.LegacyEntries
	if err != nil {
		// No result is acknowledged before the shared synchronous commit.
		for _, i := range valid {
			fail(i, err)
		}
	} else {
		r.Accepted = len(accepted)
		recording := time.Now()
		for _, event := range committed {
			e.store.RecordCommittedEvent(event)
		}
		timing.Cardinality = time.Since(recording)
	}
	r.OK = r.Failed == 0
	return r, nil
}
