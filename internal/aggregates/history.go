package aggregates

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/byPixelTV/flamedb/internal/keyspace"
	"github.com/cockroachdb/pebble/v2"
)

// ScoreHistory tracks active write contributions since the last absolute SET
// or explicit removal. Those operations start a new generation.
type ScoreHistory struct {
	Generation uint64
	Count      uint64
	KeepZero   bool
}

func scoreHistoryKey(metric, entity string) []byte {
	return []byte(keyspace.ScoreHistoryPrefix + keyspace.Component(metric) + ":" + entity)
}

func (l *Leaderboard) GetHistory(metric, entity string) (ScoreHistory, bool, error) {
	raw, closer, err := l.db.Get(scoreHistoryKey(metric, entity))
	if err == pebble.ErrNotFound {
		return ScoreHistory{}, false, nil
	}
	if err != nil {
		return ScoreHistory{}, false, err
	}
	defer closer.Close()
	if len(raw) != 17 || raw[16] > 1 {
		return ScoreHistory{}, false, errors.New("invalid leaderboard history")
	}
	return ScoreHistory{
		Generation: binary.BigEndian.Uint64(raw[:8]),
		Count:      binary.BigEndian.Uint64(raw[8:16]),
		KeepZero:   raw[16] == 1,
	}, true, nil
}

func (l *Leaderboard) HistoryForWrite(metric, entity string, current float64) (ScoreHistory, error) {
	history, known, err := l.GetHistory(metric, entity)
	if err != nil || known {
		return history, err
	}
	if current != 0 {
		history.KeepZero = true
		return history, nil
	}
	history.KeepZero, err = l.Exists(metric, entity)
	return history, err
}

func (l *Leaderboard) StageHistory(batch *pebble.Batch, metric, entity string, history ScoreHistory) error {
	var raw [17]byte
	binary.BigEndian.PutUint64(raw[:8], history.Generation)
	binary.BigEndian.PutUint64(raw[8:16], history.Count)
	if history.KeepZero {
		raw[16] = 1
	}
	return batch.Set(scoreHistoryKey(metric, entity), raw[:], nil)
}

func (l *Leaderboard) AdvanceHistory(batch *pebble.Batch, metric, entity string, keepZero bool) error {
	history, _, err := l.GetHistory(metric, entity)
	if err != nil {
		return err
	}
	if history.Generation == math.MaxUint64 {
		return errors.New("leaderboard history generation overflow")
	}
	return l.StageHistory(batch, metric, entity, ScoreHistory{Generation: history.Generation + 1, KeepZero: keepZero})
}
