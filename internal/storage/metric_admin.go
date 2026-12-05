package storage

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/byPixelTV/flamedb/internal/keyspace"
	"github.com/cockroachdb/pebble/v2"
)

// ListBoards discovers nonempty named boards without visiting each entry.
func (s *Storage) ListBoards(metric string) ([]string, error) {
	prefix := "lb:" + keyspace.Component(metric+"\x1f")
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte(prefix), UpperBound: []byte(prefix + "\xff")})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var names []string
	metricPrefix := metric + "\x1f"
	for valid := iter.First(); valid; {
		key := iter.Key()
		component, _, ok := bytes.Cut(key[len("lb:"):], []byte(":"))
		if !ok {
			return nil, fmt.Errorf("invalid board key")
		}
		encoded := string(component)
		name, ok := strings.CutPrefix(keyspace.DecodeComponent(encoded), metricPrefix)
		if !ok || name == "" {
			return nil, fmt.Errorf("invalid board key")
		}
		names = append(names, name)
		valid = iter.SeekGE([]byte("lb:" + encoded + ";"))
	}
	return names, iter.Error()
}

// StageEventValue replaces just the value, keeping the timestamp and tag indexes.
func (s *Storage) StageEventValue(batch *pebble.Batch, metric string, timestamp int64, value float64) error {
	key := eventKey(metric, timestamp)
	old, closer, err := batch.Get(key)
	if err == pebble.ErrNotFound {
		return fmt.Errorf("event not found")
	}
	if err != nil {
		return err
	}
	event, err := decodeEventValue(old, metric)
	closer.Close()
	if err != nil {
		return err
	}
	event.Value = value
	encoded, err := encodeEventValue(event)
	if err != nil {
		return err
	}
	return batch.Set(key, encoded, nil)
}

// ScanResetMetric counts the records from one snapshot. With a batch it also
// stages range tombstones for the events, tag indexes and all-time boards.
func (s *Storage) ScanResetMetric(batch *pebble.Batch, metric string) (events, entries int64, err error) {
	component := keyspace.Component(metric)
	named := keyspace.Component(metric + "\x1f")
	ranges := []struct {
		lower, upper string
		count        *int64
	}{
		{component + ":", component + ";", &events},
		{"idx:" + component + ":", "idx:" + component + ";", nil},
		{"lb:" + component + ":", "lb:" + component + ";", &entries},
		{"lb-entity:" + component + ":", "lb-entity:" + component + ";", nil},
		{"lb:" + named, "lb:" + named + "\xff", &entries},
		{"lb-entity:" + named, "lb-entity:" + named + "\xff", nil},
		{keyspace.ScoreHistoryPrefix + component + ":", keyspace.ScoreHistoryPrefix + component + ";", nil},
		{keyspace.ScoreHistoryPrefix + named, keyspace.ScoreHistoryPrefix + named + "\xff", nil},
	}
	snapshot := s.db.NewSnapshot()
	defer snapshot.Close()
	for _, span := range ranges {
		lower, upper := []byte(span.lower), []byte(span.upper)
		if span.count != nil {
			iter, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
			if err != nil {
				return 0, 0, err
			}
			for iter.First(); iter.Valid(); iter.Next() {
				(*span.count)++
			}
			if err := iter.Close(); err != nil {
				return 0, 0, err
			}
		}
		if batch != nil {
			if err := batch.DeleteRange(lower, upper, nil); err != nil {
				return 0, 0, err
			}
		}
	}
	return events, entries, nil
}
