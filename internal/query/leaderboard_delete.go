package query

import (
	"errors"
	"fmt"
	"math"
	"math/big"

	"github.com/byPixelTV/flamedb/internal/aggregates"
	"github.com/byPixelTV/flamedb/internal/storage"
	"github.com/cockroachdb/pebble/v2"
)

var noLeaderboardContribution = &storage.EventLeaderboard{}

func newWriteEvent(q *Query, boardCount int) storage.Event {
	event := storage.Event{
		Metric: q.Metric, Timestamp: q.Timestamp, Value: q.Value, Tags: q.Tags,
		Leaderboard: noLeaderboardContribution,
	}
	if boardCount > 0 {
		event.Leaderboard = &storage.EventLeaderboard{
			Value: q.Value, Targets: make(map[string]storage.LeaderboardTarget, boardCount),
		}
	}
	return event
}

// deleteLinkedEvents runs under all leaderboard stripes. Event and score
// changes are staged into the same batch, including any replica receipt.
func (e *Executor) deleteLinkedEvents(batch *pebble.Batch, q *Query, to int64, result *DeleteResult) error {
	type key struct{ metric, entity string }
	type adjustment struct {
		history aggregates.ScoreHistory
		before  float64
		after   big.Float
		exists  bool
		changed bool
		legacy  bool
	}
	states := make(map[key]*adjustment)
	load := func(metric, entity string) (*adjustment, error) {
		target := key{metric, entity}
		if state, ok := states[target]; ok {
			return state, nil
		}
		current, err := e.lb.Get(metric, entity)
		if err != nil {
			return nil, err
		}
		if math.IsNaN(current) || math.IsInf(current, 0) {
			return nil, fmt.Errorf("invalid stored leaderboard value")
		}
		exists := current != 0
		if !exists {
			exists, err = e.lb.Exists(metric, entity)
			if err != nil {
				return nil, err
			}
		}
		history, _, err := e.lb.GetHistory(metric, entity)
		if err != nil {
			return nil, err
		}
		state := &adjustment{history: history, before: current, exists: exists}
		// Sum float64 deltas exactly, even when intermediate values would
		// overflow float64. Round only the final stored value.
		state.after.SetPrec(2200).SetFloat64(current)
		states[target] = state
		return state, nil
	}
	subtract := func(state *adjustment, value float64) error {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return fmt.Errorf("invalid stored leaderboard contribution")
		}
		var delta big.Float
		state.after.Sub(&state.after, delta.SetFloat64(value))
		state.changed = true
		return nil
	}
	var err error
	result.Events, err = e.store.ScanDeleteWhere(batch, q.Metric, q.From, to, q.Where, func(event storage.Event) error {
		if event.Leaderboard == nil {
			entity := event.Tags[q.LegacyEntityTag]
			if q.LegacyEntityTag == "" || entity == "" {
				result.UnmappedEvents++
				return nil
			}
			state, err := load(q.Metric, entity)
			if err != nil {
				return err
			}
			if !state.exists {
				result.UnmappedEvents++
				return nil
			}
			// A later absolute SET or removal has already retired these
			// historical increments.
			if state.history.Generation > 0 {
				return nil
			}
			state.history.KeepZero = true
			state.legacy = true
			return subtract(state, event.Value)
		}
		for board, target := range event.Leaderboard.Targets {
			state, err := load(aggregates.BoardMetric(q.Metric, board), target.Entity)
			if err != nil {
				return err
			}
			if !state.exists || state.history.Generation != target.Generation {
				continue
			}
			if state.history.Count == 0 {
				return fmt.Errorf("missing active leaderboard contribution for entity %q", target.Entity)
			}
			state.history.Count--
			if err := subtract(state, event.Leaderboard.Value); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for target, state := range states {
		if !state.changed {
			continue
		}
		remove := state.history.Count == 0 && !state.history.KeepZero
		value := 0.0
		if !remove {
			value, _ = state.after.Float64()
			if math.IsInf(value, 0) {
				return fmt.Errorf("adjusted leaderboard value must be finite")
			}
			if state.legacy && state.history.Count == 0 && value == 0 && state.before != 0 {
				hasRemaining, err := e.hasRemainingLegacyEvent(q, to, target.entity)
				if err != nil {
					return err
				}
				if !hasRemaining {
					remove = true
					state.history.KeepZero = false
				}
			}
		}
		if remove {
			result.LeaderboardEntries++
		}
		if remove || value != state.before {
			result.ScoresAdjusted++
			if batch != nil {
				if err := e.lb.StageValueFromCurrent(batch, target.metric, target.entity, state.before, value, remove); err != nil {
					return err
				}
			}
		}
		if batch != nil {
			if err := e.lb.StageHistory(batch, target.metric, target.entity, state.history); err != nil {
				return err
			}
		}
	}
	return nil
}

var errRemainingLegacyEvent = errors.New("remaining legacy event")

// Old scores have no contribution count. Keep a zero entry when matching
// legacy events outside this delete could still contribute to it.
func (e *Executor) hasRemainingLegacyEvent(q *Query, to int64, entity string) (bool, error) {
	where := map[string]string{q.LegacyEntityTag: entity}
	_, err := e.store.ScanDeleteWhere(nil, q.Metric, 0, math.MaxInt64, where, func(event storage.Event) error {
		if event.Leaderboard != nil {
			return nil
		}
		if event.Timestamp < q.From || event.Timestamp >= to {
			return errRemainingLegacyEvent
		}
		for tag, value := range q.Where {
			if got, ok := event.Tags[tag]; !ok || got != value {
				return errRemainingLegacyEvent
			}
		}
		return nil
	})
	if errors.Is(err, errRemainingLegacyEvent) {
		return true, nil
	}
	return false, err
}
