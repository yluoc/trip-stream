package tlc

import (
	"testing"
	"time"
)

func wall(s string) int64 {
	t, err := time.Parse("2006-01-02 15:04:05", s)
	if err != nil {
		panic(err)
	}
	return t.UnixMicro()
}

func TestLocalToUTC(t *testing.T) {
	cases := []struct {
		name, local, utc string
	}{
		{"winter EST", "2025-01-15 08:00:00", "2025-01-15T13:00:00Z"},
		{"summer EDT", "2025-07-01 12:00:00", "2025-07-01T16:00:00Z"},
		{"just before gap", "2025-03-09 01:59:59", "2025-03-09T06:59:59Z"},
		// 02:30 does not exist on 2025-03-09; shifted forward by the 1 h gap to 03:30 EDT.
		{"in gap", "2025-03-09 02:30:00", "2025-03-09T07:30:00Z"},
		{"after gap", "2025-03-09 03:00:00", "2025-03-09T07:00:00Z"},
		// 01:30 occurs twice on 2025-11-02; the earlier instant (EDT) wins.
		{"in overlap", "2025-11-02 01:30:00", "2025-11-02T05:30:00Z"},
		{"after overlap", "2025-11-02 02:00:00", "2025-11-02T07:00:00Z"},
		{"before overlap", "2025-11-02 00:59:59", "2025-11-02T04:59:59Z"},
	}
	for _, c := range cases {
		got := LocalToUTC(wall(c.local)).Format(time.RFC3339)
		if got != c.utc {
			t.Errorf("%s: %s -> %s, want %s", c.name, c.local, got, c.utc)
		}
	}
	if got := LocalToUTC(wall("2025-01-15 08:00:00") + 250_000); got.Nanosecond() != 250_000_000 {
		t.Errorf("sub-second part lost: %v", got)
	}
}

func TestConversions(t *testing.T) {
	if got := DollarsToCents(18.21); got != 1821 {
		t.Errorf("18.21 -> %d", got)
	}
	if got := DollarsToCents(0.29 + 0.01); got != 30 {
		t.Errorf("0.30 -> %d", got)
	}
	if got := DollarsToCents(-0.99); got != -99 {
		t.Errorf("-0.99 -> %d", got)
	}
	if got := MilesToMetres(1); got != 1609 {
		t.Errorf("1 mi -> %d", got)
	}
	if got := MilesToMetres(2.88); got != 4635 {
		t.Errorf("2.88 mi -> %d", got)
	}
	if got := MilesToMetres(0.0003); got != 0 {
		t.Errorf("tiny -> %d", got)
	}
}

func p[T any](v T) *T { return &v }

func goodRow() rawRow {
	return rawRow{
		License:      p(UberLicense),
		Request:      p(wall("2025-01-15 08:00:00")),
		OnScene:      p(wall("2025-01-15 08:03:00")),
		Pickup:       p(wall("2025-01-15 08:04:00")),
		Dropoff:      p(wall("2025-01-15 08:20:00")),
		PULocationID: p(int32(161)),
		DOLocationID: p(int32(237)),
		TripMiles:    p(2.0),
		TripTime:     p(int64(960)),
		BaseFare:     p(18.21),
		Tolls:        p(0.0),
		Tips:         p(3.0),
		DriverPay:    p(15.71),
	}
}

func TestCleanKeepsGoodRow(t *testing.T) {
	r := goodRow()
	trip, reason := clean(&r)
	if reason != Kept {
		t.Fatalf("dropped: %s", reason)
	}
	if trip.RequestTime.Format(time.RFC3339) != "2025-01-15T13:00:00Z" ||
		trip.OnSceneTime.Format(time.RFC3339) != "2025-01-15T13:03:00Z" ||
		trip.DistanceM != 3219 || trip.TripTimeS != 960 ||
		trip.Fare.BasePassengerCents != 1821 || trip.Fare.TipsCents != 300 || trip.Fare.DriverPayCents != 1571 ||
		trip.Fare.SalesTaxCents != 0 {
		t.Fatalf("bad mapping: %+v", trip)
	}
}

func TestCleanRules(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*rawRow)
		want Reason
	}{
		{"lyft", func(r *rawRow) { r.License = p("HV0005") }, NotUber},
		{"null license", func(r *rawRow) { r.License = nil }, NotUber},
		{"null pickup", func(r *rawRow) { r.Pickup = nil }, MissingField},
		{"null fare", func(r *rawRow) { r.BaseFare = nil }, MissingField},
		{"zone 0", func(r *rawRow) { r.PULocationID = p(int32(0)) }, BadZone},
		{"zone 266", func(r *rawRow) { r.DOLocationID = p(int32(266)) }, BadZone},
		{"zero miles", func(r *rawRow) { r.TripMiles = p(0.0) }, NonPositiveMiles},
		{"negative miles", func(r *rawRow) { r.TripMiles = p(-1.0) }, NonPositiveMiles},
		{"zero time", func(r *rawRow) { r.TripTime = p(int64(0)) }, NonPositiveTime},
		{"dropoff before pickup", func(r *rawRow) { r.Dropoff = p(wall("2025-01-15 08:03:59")) }, DropoffBeforePickup},
		{"pickup before request", func(r *rawRow) { r.Pickup = p(wall("2025-01-15 07:59:59")); r.OnScene = nil }, PickupBeforeRequest},
		{"too long", func(r *rawRow) { r.Dropoff = p(wall("2025-01-15 12:00:01")) }, TooLong},
		{"too fast", func(r *rawRow) { r.TripMiles = p(30.0); r.TripTime = p(int64(1200)) }, ImplausibleSpeed},
		{"fare below $1", func(r *rawRow) { r.BaseFare = p(0.99) }, FareOutOfRange},
		{"negative fare", func(r *rawRow) { r.BaseFare = p(-5.0) }, FareOutOfRange},
		{"fare above $500", func(r *rawRow) { r.BaseFare = p(500.01) }, FareOutOfRange},
	}
	for _, c := range cases {
		r := goodRow()
		c.mut(&r)
		if _, got := clean(&r); got != c.want {
			t.Errorf("%s: got %s, want %s", c.name, got, c.want)
		}
	}
}

func TestCleanBoundariesKept(t *testing.T) {
	for name, mut := range map[string]func(*rawRow){
		"exactly 4h":        func(r *rawRow) { r.Dropoff = p(wall("2025-01-15 12:00:00")) },
		"exactly 80 mph":    func(r *rawRow) { r.TripMiles = p(20.0); r.TripTime = p(int64(900)) },
		"exactly $1":        func(r *rawRow) { r.BaseFare = p(1.0) },
		"exactly $500":      func(r *rawRow) { r.BaseFare = p(500.0) },
		"zones 264 and 265": func(r *rawRow) { r.PULocationID = p(int32(264)); r.DOLocationID = p(int32(265)) },
		"pickup at request": func(r *rawRow) { r.Pickup = r.Request; r.OnScene = r.Request },
	} {
		r := goodRow()
		mut(&r)
		if _, got := clean(&r); got != Kept {
			t.Errorf("%s: dropped as %s", name, got)
		}
	}
}

func TestOnSceneOutsideSpanIsDropped(t *testing.T) {
	for name, on := range map[string]*int64{
		"null":           nil,
		"before request": p(wall("2025-01-15 07:59:00")),
		"after pickup":   p(wall("2025-01-15 08:05:00")),
	} {
		r := goodRow()
		r.OnScene = on
		trip, reason := clean(&r)
		if reason != Kept || !trip.OnSceneTime.IsZero() {
			t.Errorf("%s: reason %s, on_scene %v", name, reason, trip.OnSceneTime)
		}
	}
}
