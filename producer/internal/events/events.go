// Package events derives trip lifecycle events from cleaned trips and encodes
// them against schemas/trip_event.avsc.
package events

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/yluoc/tripstream/producer/internal/tlc"
)

const Subject = "trip-events-value"

type Type int8

// Declaration order is the within-trip order, used to break event_time ties.
const (
	Requested Type = iota
	Arrived
	Started
	Completed
)

var typeNames = [...]string{"TripRequested", "DriverArrived", "TripStarted", "TripCompleted"}
var typeCodes = [...]string{"req", "arr", "pu", "do"}

func (t Type) String() string { return typeNames[t] }

// Types lists every event type in within-trip order.
func Types() []Type { return []Type{Requested, Arrived, Started, Completed} }

type TripEvent struct {
	EventID   string    `avro:"event_id"`
	TripID    string    `avro:"trip_id"`
	EventTime time.Time `avro:"event_time"`
	ZoneID    int32     `avro:"zone_id"`
	Payload   any       `avro:"payload"`
}

type TripRequested struct{}

type DriverArrived struct{}

type TripStarted struct {
	RequestTime time.Time `avro:"request_time"`
}

type TripCompleted struct {
	PickupZoneID             int32 `avro:"pickup_zone_id"`
	DistanceM                int32 `avro:"distance_m"`
	DurationS                int32 `avro:"duration_s"`
	BaseFareCents            int64 `avro:"base_fare_cents"`
	TollsCents               int64 `avro:"tolls_cents"`
	CongestionSurchargeCents int64 `avro:"congestion_surcharge_cents"`
	CBDCongestionFeeCents    int64 `avro:"cbd_congestion_fee_cents"`
	AirportFeeCents          int64 `avro:"airport_fee_cents"`
	TipsCents                int64 `avro:"tips_cents"`
	DriverPayCents           int64 `avro:"driver_pay_cents"`
	SharedRequest            *bool `avro:"shared_request"`
}

func init() {
	// hamba resolves union branches of an `any` field through this registry.
	avro.Register("tripstream.events.TripRequested", TripRequested{})
	avro.Register("tripstream.events.DriverArrived", DriverArrived{})
	avro.Register("tripstream.events.TripStarted", TripStarted{})
	avro.Register("tripstream.events.TripCompleted", TripCompleted{})
}

func (e *TripEvent) Type() Type {
	switch e.Payload.(type) {
	case TripRequested:
		return Requested
	case DriverArrived:
		return Arrived
	case TripStarted:
		return Started
	case TripCompleted:
		return Completed
	}
	panic(fmt.Sprintf("unknown payload %T", e.Payload))
}

// Derive returns the trip's events in within-trip order. Times are truncated to
// milliseconds, the schema's precision; TLC times are whole seconds anyway.
func Derive(t tlc.Trip) []TripEvent {
	ms := func(x time.Time) time.Time { return x.Truncate(time.Millisecond) }
	ev := func(typ Type, at time.Time, zone int32, p any) TripEvent {
		return TripEvent{EventID: t.ID + "/" + typeCodes[typ], TripID: t.ID, EventTime: ms(at), ZoneID: zone, Payload: p}
	}
	out := make([]TripEvent, 0, 4)
	out = append(out, ev(Requested, t.RequestTime, t.PickupZone, TripRequested{}))
	if !t.OnSceneTime.IsZero() {
		out = append(out, ev(Arrived, t.OnSceneTime, t.PickupZone, DriverArrived{}))
	}
	out = append(out, ev(Started, t.PickupTime, t.PickupZone, TripStarted{RequestTime: ms(t.RequestTime)}))
	out = append(out, ev(Completed, t.DropoffTime, t.DropoffZone, TripCompleted{
		PickupZoneID:             t.PickupZone,
		DistanceM:                t.DistanceM,
		DurationS:                t.TripTimeS,
		BaseFareCents:            t.Fare.BasePassengerCents,
		TollsCents:               t.Fare.TollsCents,
		CongestionSurchargeCents: t.Fare.CongestionSurchargeCents,
		CBDCongestionFeeCents:    t.Fare.CBDCongestionFeeCents,
		AirportFeeCents:          t.Fare.AirportFeeCents,
		TipsCents:                t.Fare.TipsCents,
		DriverPayCents:           t.Fare.DriverPayCents,
		SharedRequest:            t.SharedRequest,
	}))
	return out
}

// Less is the global replay order: event_time, then trip_id, then within-trip order.
func Less(a, b *TripEvent) bool {
	if !a.EventTime.Equal(b.EventTime) {
		return a.EventTime.Before(b.EventTime)
	}
	if a.TripID != b.TripID {
		return a.TripID < b.TripID
	}
	return a.Type() < b.Type()
}

func ParseSchema(text string) (avro.Schema, error) { return avro.Parse(text) }

const goldenTime = "2006-01-02T15:04:05.000Z"

// GoldenJSON is the canonical one-line form used by testdata/events.golden.jsonl.
// Keys are sorted (encoding/json sorts map keys) and times are fixed-width UTC, so
// another engine can reproduce the bytes exactly.
func GoldenJSON(e *TripEvent) ([]byte, error) {
	m := map[string]any{
		"event_id":   e.EventID,
		"trip_id":    e.TripID,
		"type":       e.Type().String(),
		"event_time": e.EventTime.UTC().Format(goldenTime),
		"zone_id":    e.ZoneID,
	}
	switch p := e.Payload.(type) {
	case TripStarted:
		m["request_time"] = p.RequestTime.UTC().Format(goldenTime)
	case TripCompleted:
		m["pickup_zone_id"] = p.PickupZoneID
		m["distance_m"] = p.DistanceM
		m["duration_s"] = p.DurationS
		m["base_fare_cents"] = p.BaseFareCents
		m["tolls_cents"] = p.TollsCents
		m["congestion_surcharge_cents"] = p.CongestionSurchargeCents
		m["cbd_congestion_fee_cents"] = p.CBDCongestionFeeCents
		m["airport_fee_cents"] = p.AirportFeeCents
		m["tips_cents"] = p.TipsCents
		m["driver_pay_cents"] = p.DriverPayCents
		if p.SharedRequest != nil {
			m["shared_request"] = *p.SharedRequest
		}
	}
	return json.Marshal(m)
}
