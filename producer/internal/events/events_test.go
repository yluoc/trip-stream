package events

import (
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/yluoc/tripstream/producer/internal/tlc"
)

func loadSchema(t *testing.T) avro.Schema {
	t.Helper()
	text, err := os.ReadFile("../../../schemas/trip_event.avsc")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ParseSchema(string(text))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sampleTrip() tlc.Trip {
	base := time.Date(2025, 1, 15, 13, 0, 0, 0, time.UTC)
	return tlc.Trip{
		ID:          "abc-000000001",
		RequestTime: base,
		OnSceneTime: base.Add(3 * time.Minute),
		PickupTime:  base.Add(4 * time.Minute),
		DropoffTime: base.Add(20 * time.Minute),
		PickupZone:  161,
		DropoffZone: 237,
		DistanceM:   3219,
		TripTimeS:   960,
		Fare:        tlc.Fare{BasePassengerCents: 1821, TollsCents: 0, TipsCents: 300, DriverPayCents: 1571, CongestionSurchargeCents: 275, CBDCongestionFeeCents: 75},
	}
}

func TestAvroRoundTrip(t *testing.T) {
	schema := loadSchema(t)
	for _, e := range Derive(sampleTrip()) {
		b, err := avro.Marshal(schema, e)
		if err != nil {
			t.Fatalf("%s: %v", e.Type(), err)
		}
		var got TripEvent
		if err := avro.Unmarshal(schema, b, &got); err != nil {
			t.Fatalf("%s: %v", e.Type(), err)
		}
		got.EventTime = got.EventTime.UTC()
		if p, ok := got.Payload.(TripStarted); ok {
			p.RequestTime = p.RequestTime.UTC()
			got.Payload = p
		}
		if !reflect.DeepEqual(got, e) {
			t.Fatalf("round trip:\n got %#v\nwant %#v", got, e)
		}
	}
}

func TestDeriveSkipsUnknownArrival(t *testing.T) {
	trip := sampleTrip()
	trip.OnSceneTime = time.Time{}
	evs := Derive(trip)
	if len(evs) != 3 {
		t.Fatalf("got %d events, want 3", len(evs))
	}
	for _, e := range evs {
		if e.Type() == Arrived {
			t.Fatal("DriverArrived emitted without an arrival time")
		}
	}
}

func TestDeriveFields(t *testing.T) {
	evs := Derive(sampleTrip())
	wantIDs := []string{"abc-000000001/req", "abc-000000001/arr", "abc-000000001/pu", "abc-000000001/do"}
	for i, e := range evs {
		if e.EventID != wantIDs[i] {
			t.Errorf("event %d id %s, want %s", i, e.EventID, wantIDs[i])
		}
		if i > 0 && !Less(&evs[i-1], &e) {
			t.Errorf("events not in order at %d", i)
		}
	}
	if evs[3].ZoneID != 237 || evs[3].Payload.(TripCompleted).PickupZoneID != 161 {
		t.Errorf("completed zones wrong: %+v", evs[3])
	}
	if evs[2].Payload.(TripStarted).RequestTime != sampleTrip().RequestTime {
		t.Error("TripStarted must carry request_time")
	}
}

func TestGoldenJSONIsCanonical(t *testing.T) {
	e := Derive(sampleTrip())[2]
	b, err := GoldenJSON(&e)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"event_id":"abc-000000001/pu","event_time":"2025-01-15T13:04:00.000Z","request_time":"2025-01-15T13:00:00.000Z","trip_id":"abc-000000001","type":"TripStarted","zone_id":161}`
	if string(b) != want {
		t.Fatalf("got  %s\nwant %s", b, want)
	}
}
