package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
)

const eventBinaryVersion byte = 1

// Keep the leaderboard extension outside the legacy tag record. Older binary
// readers and the windowed leaderboard fast path can still read the event.
const eventLeaderboardExtension byte = 1

type eventFields Event

type storedEventJSON struct {
	eventFields
	Leaderboard *EventLeaderboard `json:"leaderboard,omitempty"`
}

func encodeLargeEvent(e Event) ([]byte, error) {
	return json.Marshal(storedEventJSON{eventFields: eventFields(e), Leaderboard: e.Leaderboard})
}

// eventEntityValue reads only the score and requested tag. Binary events do not
// allocate a tag map or copy strings; the returned ID borrows data until the
// caller advances/closes its iterator or releases its Get value. Legacy JSON
// values remain readable without a migration.
func eventEntityValue(data []byte, tag string) (id []byte, value float64, found bool, err error) {
	if len(data) == 0 || data[0] != eventBinaryVersion {
		e, err := decodeEventValue(data, "")
		if err != nil {
			return nil, 0, false, err
		}
		entity, ok := e.Tags[tag]
		return []byte(entity), e.Value, ok, nil
	}
	if len(data) < 19 {
		return nil, 0, false, errors.New("invalid event encoding")
	}
	value = math.Float64frombits(binary.BigEndian.Uint64(data[9:17]))
	count := int(binary.BigEndian.Uint16(data[17:19]))
	off := 19
	for i := 0; i < count; i++ {
		if len(data)-off < 2 {
			return nil, 0, false, errors.New("invalid event encoding")
		}
		klen := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if len(data)-off < klen+2 {
			return nil, 0, false, errors.New("invalid event encoding")
		}
		key := data[off : off+klen]
		off += klen
		vlen := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if len(data)-off < vlen {
			return nil, 0, false, errors.New("invalid event encoding")
		}
		if string(key) == tag {
			id, found = data[off:off+vlen], true
		}
		off += vlen
	}
	return id, value, found, nil
}

func encodeEventValue(e Event) ([]byte, error) {
	if len(e.Tags) > math.MaxUint16 {
		return encodeLargeEvent(e)
	}

	size := 1 + 8 + 8 + 2
	for k, v := range e.Tags {
		if len(k) > math.MaxUint16 || len(v) > math.MaxUint16 {
			return encodeLargeEvent(e)
		}
		size += 2 + len(k) + 2 + len(v)
	}
	if e.Leaderboard != nil {
		size++
		targets := e.Leaderboard.Targets
		if len(targets) > math.MaxUint16 {
			return encodeLargeEvent(e)
		}
		if len(targets) > 0 {
			size += 8 + 2
			for board, target := range targets {
				if len(board) > math.MaxUint16 || len(target.Entity) > math.MaxUint16 {
					return encodeLargeEvent(e)
				}
				size += 2 + len(board) + 2 + len(target.Entity) + 8
			}
		}
	}

	buf := make([]byte, size)
	buf[0] = eventBinaryVersion
	off := 1
	binary.BigEndian.PutUint64(buf[off:], uint64(e.Timestamp))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], math.Float64bits(e.Value))
	off += 8
	binary.BigEndian.PutUint16(buf[off:], uint16(len(e.Tags)))
	off += 2

	for k, v := range e.Tags {
		binary.BigEndian.PutUint16(buf[off:], uint16(len(k)))
		off += 2
		copy(buf[off:], k)
		off += len(k)

		binary.BigEndian.PutUint16(buf[off:], uint16(len(v)))
		off += 2
		copy(buf[off:], v)
		off += len(v)
	}

	if e.Leaderboard != nil {
		tail := append(buf[:off], eventLeaderboardExtension)
		if targets := e.Leaderboard.Targets; len(targets) > 0 {
			tail = binary.BigEndian.AppendUint64(tail, math.Float64bits(e.Leaderboard.Value))
			tail = binary.BigEndian.AppendUint16(tail, uint16(len(targets)))
			for board, target := range targets {
				tail = append(binary.BigEndian.AppendUint16(tail, uint16(len(board))), board...)
				tail = append(binary.BigEndian.AppendUint16(tail, uint16(len(target.Entity))), target.Entity...)
				tail = binary.BigEndian.AppendUint64(tail, target.Generation)
			}
		}
		return tail, nil
	}
	return buf, nil
}

func decodeEventValue(data []byte, metric string) (Event, error) {
	if len(data) == 0 {
		return Event{}, errors.New("empty event")
	}

	if data[0] != eventBinaryVersion {
		var stored storedEventJSON
		if err := json.Unmarshal(data, &stored); err != nil {
			return Event{}, err
		}
		e := Event(stored.eventFields)
		e.Leaderboard = stored.Leaderboard
		if metric != "" {
			e.Metric = metric
		}
		return e, nil
	}

	off := 1
	if len(data) < off+8+8+2 {
		return Event{}, errors.New("invalid event encoding")
	}

	ts := int64(binary.BigEndian.Uint64(data[off:]))
	off += 8
	value := math.Float64frombits(binary.BigEndian.Uint64(data[off:]))
	off += 8
	tagCount := int(binary.BigEndian.Uint16(data[off:]))
	off += 2

	var tags map[string]string
	if tagCount > 0 {
		tags = make(map[string]string, tagCount)
	}

	for i := 0; i < tagCount; i++ {
		if len(data) < off+2 {
			return Event{}, errors.New("invalid event encoding")
		}
		klen := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if len(data) < off+klen+2 {
			return Event{}, errors.New("invalid event encoding")
		}
		key := string(data[off : off+klen])
		off += klen

		vlen := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if len(data) < off+vlen {
			return Event{}, errors.New("invalid event encoding")
		}
		val := string(data[off : off+vlen])
		off += vlen
		tags[key] = val
	}

	leaderboard, err := decodeEventLeaderboard(data[off:])
	if err != nil {
		return Event{}, err
	}
	return Event{Timestamp: ts, Metric: metric, Value: value, Tags: tags, Leaderboard: leaderboard}, nil
}

func decodeEventLeaderboard(data []byte) (*EventLeaderboard, error) {
	if len(data) == 0 {
		return nil, nil
	}
	invalid := errors.New("invalid event leaderboard encoding")
	if data[0] != eventLeaderboardExtension {
		return nil, invalid
	}
	if len(data) == 1 {
		return &EventLeaderboard{}, nil
	}
	if len(data) < 11 {
		return nil, invalid
	}
	value := math.Float64frombits(binary.BigEndian.Uint64(data[1:9]))
	count := int(binary.BigEndian.Uint16(data[9:11]))
	targets := make(map[string]LeaderboardTarget, min(count, (len(data)-11)/12))
	data = data[11:]
	for range count {
		board, rest, ok := readEventString(data)
		if !ok {
			return nil, invalid
		}
		entity, rest, ok := readEventString(rest)
		if !ok || entity == "" || len(rest) < 8 {
			return nil, invalid
		}
		targets[board] = LeaderboardTarget{Entity: entity, Generation: binary.BigEndian.Uint64(rest[:8])}
		data = rest[8:]
	}
	if len(data) != 0 || count == 0 || len(targets) != count || math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, invalid
	}
	return &EventLeaderboard{Value: value, Targets: targets}, nil
}

func readEventString(data []byte) (string, []byte, bool) {
	if len(data) < 2 {
		return "", nil, false
	}
	length := int(binary.BigEndian.Uint16(data[:2]))
	if len(data)-2 < length {
		return "", nil, false
	}
	return string(data[2 : 2+length]), data[2+length:], true
}
