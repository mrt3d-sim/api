// Package events decodes simulator stream messages (snapshot or delta) from raw JSON.
package events

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/mrt3d-sim/api/internal/contracts"
)

// Kind is the stream message type.
type Kind string

const (
	KindSnapshot Kind = "snapshot"
	KindDelta    Kind = "delta"
)

// Event is one decoded stream message. Exactly one of Snapshot or Delta is set; Raw holds the
// original bytes.
type Event struct {
	Kind     Kind
	Seq      int64
	Snapshot *contracts.Snapshot
	Delta    *contracts.Delta
	Raw      []byte
}

// Decode parses raw into an Event and rejects unknown message types. Raw is copied.
func Decode(raw []byte) (Event, error) {
	var head struct {
		Type Kind `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	ev := Event{Kind: head.Type, Raw: bytes.Clone(raw)}
	switch head.Type {
	case KindSnapshot:
		var s contracts.Snapshot
		if err := json.Unmarshal(raw, &s); err != nil {
			return Event{}, fmt.Errorf("decode snapshot: %w", err)
		}
		ev.Snapshot, ev.Seq = &s, s.Seq
	case KindDelta:
		var d contracts.Delta
		if err := json.Unmarshal(raw, &d); err != nil {
			return Event{}, fmt.Errorf("decode delta: %w", err)
		}
		ev.Delta, ev.Seq = &d, d.Seq
	default:
		return Event{}, fmt.Errorf("decode event: unknown type %q", head.Type)
	}
	return ev, nil
}
