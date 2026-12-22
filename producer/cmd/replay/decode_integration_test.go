//go:build integration

package main

import (
	"context"
	"sync"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/yluoc/tripstream/producer/internal/events"
)

// Decoder reads the replayed topic back: it decodes registry wire-format records, resolving each writer schema id
// through the registry the first time it is seen.
type Decoder struct {
	reg   *sr.Client
	mu    sync.Mutex
	serde sr.Serde
}

func newDecoder(reg *sr.Client) *Decoder { return &Decoder{reg: reg} }

func (d *Decoder) Decode(ctx context.Context, b []byte) (events.TripEvent, error) {
	var e events.TripEvent
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.serde.Decode(b, &e); err == nil {
		return normalize(e), nil
	}
	id, _, err := (&sr.ConfluentHeader{}).DecodeID(b)
	if err != nil {
		return e, err
	}
	s, err := d.reg.SchemaByID(ctx, id)
	if err != nil {
		return e, err
	}
	schema, err := avro.Parse(s.Schema)
	if err != nil {
		return e, err
	}
	d.serde.Register(id, events.TripEvent{}, sr.DecodeFn(func(b []byte, v any) error { return avro.Unmarshal(schema, b, v) }))
	if err := d.serde.Decode(b, &e); err != nil {
		return e, err
	}
	return normalize(e), nil
}

// normalize puts decoded times in UTC, as Derive produces them.
func normalize(e events.TripEvent) events.TripEvent {
	e.EventTime = e.EventTime.UTC()
	if p, ok := e.Payload.(events.TripStarted); ok {
		p.RequestTime = p.RequestTime.UTC()
		e.Payload = p
	}
	return e
}
