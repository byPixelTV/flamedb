package aggregates

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/byPixelTV/flamedb/internal/keyspace"
	"github.com/byPixelTV/flamedb/internal/types"
	"github.com/cockroachdb/pebble/v2"
)

// LeaderboardEntry aliases types.LeaderboardEntry for backward compatibility.
type LeaderboardEntry = types.LeaderboardEntry

type Leaderboard struct {
	db *pebble.DB
	mu [1024]sync.Mutex // Bounded striped locks for entity mutations.
}

func New(db *pebble.DB) *Leaderboard {
	return &Leaderboard{db: db}
}

// BoardMetric isolates a named board while retaining the legacy default keys.
// The separator cannot occur in a protocol metric name.
func BoardMetric(metric, board string) string {
	if board == "" {
		return metric
	}
	return metric + "\x1f" + board
}

// key format: lb:metric:inverted_score:entity
// Invert scores so Pebble range scans return descending score order.
func lbKey(metric, entityID string, value float64) []byte {
	inverted := math.MaxUint64 - math.Float64bits(value)
	score := make([]byte, 8)
	binary.BigEndian.PutUint64(score, inverted)
	return []byte("lb:" + keyspace.Component(metric) + ":" + string(score) + ":" + entityID)
}

func lbEntityKey(metric, entityID string) []byte {
	return []byte("lb-entity:" + keyspace.Component(metric) + ":" + entityID)
}

func encodeFloat64(v float64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, math.Float64bits(v))
	return buf
}

func decodeFloat64(b []byte) (float64, bool) {
	if len(b) != 8 {
		return 0, false
	}
	return math.Float64frombits(binary.BigEndian.Uint64(b)), true
}

func (l *Leaderboard) lockFor(metric, entityID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(metric + ":" + entityID))
	return &l.mu[h.Sum32()%uint32(len(l.mu))]
}

func (l *Leaderboard) Increment(metric, entityID string, delta float64) error {
	mu := l.lockFor(metric, entityID)
	mu.Lock()
	defer mu.Unlock()
	current, err := l.Get(metric, entityID)
	if err != nil {
		return err
	}
	return l.setLocked(metric, entityID, current, current+delta)
}

func (l *Leaderboard) Set(metric, entityID string, value float64) error {
	mu := l.lockFor(metric, entityID)
	mu.Lock()
	defer mu.Unlock()
	current, err := l.Get(metric, entityID)
	if err != nil {
		return err
	}
	return l.setLocked(metric, entityID, current, value)
}

func (l *Leaderboard) setLocked(metric, entityID string, current, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("leaderboard value must be finite")
	}
	if value == 0 {
		value = 0
	} // Canonical positive zero.
	batch := l.db.NewBatch()
	defer batch.Close()
	if err := batch.Delete(lbKey(metric, entityID, current), nil); err != nil {
		return err
	}
	val, err := json.Marshal(LeaderboardEntry{EntityID: entityID, Value: value})
	if err != nil {
		return err
	}
	if err = batch.Set(lbKey(metric, entityID, value), val, nil); err != nil {
		return err
	}
	if err = batch.Set(lbEntityKey(metric, entityID), encodeFloat64(value), nil); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

func (l *Leaderboard) Get(metric, entityID string) (float64, error) {
	return l.GetWithLookupStats(metric, entityID, nil)
}

// LookupStats counts legacy fallback scans, without retaining any entity data.
type LookupStats struct {
	LegacyScans, LegacyEntries int
}

func (l *Leaderboard) GetWithLookupStats(metric, entityID string, stats *LookupStats) (float64, error) {
	// O(1) lookup via entity index
	data, closer, err := l.db.Get(lbEntityKey(metric, entityID))
	if err == nil {
		defer closer.Close()
		if v, ok := decodeFloat64(data); ok {
			return v, nil
		}
	}
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return 0, err
	}

	// Fallback: scan legacy data without an entity index.
	if stats != nil {
		stats.LegacyScans++
	}
	prefix := []byte("lb:" + keyspace.Component(metric) + ":")
	iter, err := l.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: []byte("lb:" + keyspace.Component(metric) + ";"),
	})
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		if stats != nil {
			stats.LegacyEntries++
		}
		data := iter.Value()
		if id, ok := plainLegacyEntity(data); ok && string(id) != entityID {
			continue
		}
		var entry LeaderboardEntry
		if err := json.Unmarshal(data, &entry); err != nil {
			continue
		}
		if entry.EntityID == entityID {
			return entry.Value, nil
		}
	}
	return 0, nil
}

func (l *Leaderboard) Delete(metric, entityID string) error {
	mu := l.lockFor(metric, entityID)
	mu.Lock()
	defer mu.Unlock()
	current, err := l.Get(metric, entityID)
	if err != nil {
		return err
	}
	batch := l.db.NewBatch()
	defer batch.Close()
	batch.Delete(lbKey(metric, entityID, current), pebble.Sync)
	batch.Delete(lbEntityKey(metric, entityID), pebble.Sync)
	return batch.Commit(pebble.Sync)
}

func (l *Leaderboard) TopN(metric string, limit, offset int) ([]LeaderboardEntry, error) {
	if limit < 0 || offset < 0 {
		return nil, fmt.Errorf("invalid pagination")
	}
	results := []LeaderboardEntry{}
	err := l.VisitRanked(metric, func(entry LeaderboardEntry) bool {
		if offset > 0 {
			offset--
		} else {
			results = append(results, entry)
		}
		return limit == 0 || len(results) < limit
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// VisitRanked scans both signed score ranges on one consistent iterator. The
// visitor may stop early without building an in-memory copy of the board.
func (l *Leaderboard) VisitRanked(metric string, visit func(LeaderboardEntry) bool) error {
	prefix := []byte("lb:" + keyspace.Component(metric) + ":")
	split := append(append([]byte(nil), prefix...), 0x80)
	iter, err := l.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: []byte("lb:" + keyspace.Component(metric) + ";")})
	if err != nil {
		return err
	}
	defer iter.Close()
	// Preserve the on-disk format: nonnegative scores scan forward, negative
	// scores backward. This fixes signed ordering without a data migration.
	for _, negative := range []bool{false, true} {
		position, advance := iter.SeekGE, iter.Next
		if negative {
			position, advance = iter.SeekLT, iter.Prev
		}
		for valid := position(split); valid; valid = advance() {
			var entry LeaderboardEntry
			if err := json.Unmarshal(iter.Value(), &entry); err != nil {
				return err
			}
			if !visit(entry) {
				return nil
			}
		}
		if err := iter.Error(); err != nil {
			return err
		}
	}
	return nil
}

// AtomicMutation holds the entity lock until events, scores and receipts commit.
func (l *Leaderboard) AtomicMutation(metric, entity string, fn func(*pebble.Batch) error) error {
	return l.AtomicMutationMany([]string{metric + ":" + entity}, fn)
}

// AtomicMutationMany locks all affected entities in stable order for one batch.
func (l *Leaderboard) AtomicMutationMany(keys []string, fn func(*pebble.Batch) error) error {
	return l.AtomicMutationManyTimed(keys, fn, nil)
}

// AtomicReset excludes entity mutations for the duration of a metric reset.
func (l *Leaderboard) AtomicReset(fn func(*pebble.Batch) error) error {
	ordered := make([]int, len(l.mu))
	for i := range ordered {
		ordered[i] = i
	}
	return l.atomicMutation(ordered, fn, nil)
}

// MutationTiming separates synchronous commit from entity locking and staging.
// Stage contains the callback's reads and writes; these are nested measurements.
type MutationTiming struct {
	LockWait, Stage, Commit time.Duration
}

func (l *Leaderboard) AtomicMutationManyTimed(keys []string, fn func(*pebble.Batch) error, timing *MutationTiming) error {
	if timing != nil {
		*timing = MutationTiming{}
	}
	indices := make(map[uint32]struct{}, len(keys))
	for _, key := range keys {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		indices[h.Sum32()%uint32(len(l.mu))] = struct{}{}
	}
	ordered := make([]int, 0, len(indices))
	for index := range indices {
		ordered = append(ordered, int(index))
	}
	sort.Ints(ordered)
	return l.atomicMutation(ordered, fn, timing)
}

func (l *Leaderboard) atomicMutation(ordered []int, fn func(*pebble.Batch) error, timing *MutationTiming) error {
	var started time.Time
	if timing != nil {
		started = time.Now()
	}
	for _, index := range ordered {
		l.mu[index].Lock()
	}
	if timing != nil {
		timing.LockWait = time.Since(started)
	}
	defer func() {
		for i := len(ordered) - 1; i >= 0; i-- {
			l.mu[ordered[i]].Unlock()
		}
	}()
	batch := l.db.NewIndexedBatch()
	defer batch.Close()
	if timing != nil {
		started = time.Now()
	}
	err := fn(batch)
	if timing != nil {
		timing.Stage = time.Since(started)
	}
	if err != nil {
		return err
	}
	if timing != nil {
		started = time.Now()
	}
	err = batch.Commit(pebble.Sync)
	if timing != nil {
		timing.Commit = time.Since(started)
	}
	return err
}

func (l *Leaderboard) StageValue(batch *pebble.Batch, metric, entity string, value float64, remove bool) error {
	current, err := l.Get(metric, entity)
	if err != nil {
		return err
	}
	return l.StageValueFromCurrent(batch, metric, entity, current, value, remove)
}

// StageValueFromCurrent stages a score using the caller's locked, current value.
// Batch callers supply the previous staged score, so repeated updates remove
// intermediate sort keys and retain the original float64 accumulation order.
func (l *Leaderboard) StageValueFromCurrent(batch *pebble.Batch, metric, entity string, current, value float64, remove bool) error {
	if err := batch.Delete(lbKey(metric, entity, current), nil); err != nil {
		return err
	}
	if remove {
		return batch.Delete(lbEntityKey(metric, entity), nil)
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("leaderboard value must be finite")
	}
	if value == 0 {
		value = 0
	}
	data, err := json.Marshal(LeaderboardEntry{EntityID: entity, Value: value})
	if err != nil {
		return err
	}
	if err := batch.Set(lbKey(metric, entity, value), data, nil); err != nil {
		return err
	}
	return batch.Set(lbEntityKey(metric, entity), encodeFloat64(value), nil)
}

// Exists distinguishes missing entries from entries with a score of zero.
func (l *Leaderboard) Exists(metric, entity string) (bool, error) {
	_, closer, err := l.db.Get(lbEntityKey(metric, entity))
	if err == pebble.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	closer.Close()
	return true, nil
}
