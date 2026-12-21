package events

import (
	"context"
	"sync"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"
)

// Decoder decodes registry wire-format records, resolving each writer schema id
// through the registry the first time it is seen.
type Decoder struct {
	reg   *sr.Client
	mu    sync.Mutex
	serde sr.Serde
}

func NewDecoder(reg *sr.Client) *Decoder { return &Decoder{reg: reg} }

func (d *Decoder) Decode(ctx context.Context, b []byte) (TripEvent, error) {
	var e TripEvent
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
	d.serde.Register(id, TripEvent{}, sr.DecodeFn(func(b []byte, v any) error { return avro.Unmarshal(schema, b, v) }))
	if err := d.serde.Decode(b, &e); err != nil {
		return e, err
	}
	return normalize(e), nil
}

// normalize puts decoded times in UTC, as Derive produces them.
func normalize(e TripEvent) TripEvent {
	e.EventTime = e.EventTime.UTC()
	if p, ok := e.Payload.(TripStarted); ok {
		p.RequestTime = p.RequestTime.UTC()
		e.Payload = p
	}
	return e
}
