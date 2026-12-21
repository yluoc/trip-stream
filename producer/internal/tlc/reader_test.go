package tlc

import (
	"errors"
	"testing"
)

const fixture = "testdata/fixture.parquet"

func TestReadTripsFixture(t *testing.T) {
	var trips []Trip
	stats, err := ReadTrips([]string{fixture}, func(tr Trip) error {
		trips = append(trips, tr)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	st := stats[0]
	var sum int64
	for _, r := range Reasons() {
		sum += st.Count(r)
	}
	if sum != st.Rows || st.Rows != 1999 {
		t.Fatalf("rows %d, reasons sum to %d", st.Rows, sum)
	}
	if int64(len(trips)) != st.Count(Kept) {
		t.Fatalf("emitted %d trips, kept %d", len(trips), st.Count(Kept))
	}
	if st.Count(NotUber) == 0 {
		t.Error("fixture should contain non-Uber rows that get filtered")
	}
	for i := 1; i < len(trips); i++ {
		a, b := trips[i-1], trips[i]
		if b.RequestTime.Before(a.RequestTime) || (b.RequestTime.Equal(a.RequestTime) && b.ID <= a.ID) {
			t.Fatalf("not in (request_time, id) order at %d: %s %s / %s %s", i, a.RequestTime, a.ID, b.RequestTime, b.ID)
		}
	}
	if got := trips[0].ID[:12]; got != st.SHA256[:12] {
		t.Errorf("trip id prefix %s, file sha %s", got, st.SHA256)
	}
}

func TestReadTripsStopsOnCallbackError(t *testing.T) {
	boom := errors.New("boom")
	_, err := ReadTrips([]string{fixture}, func(Trip) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
}

func TestTripID(t *testing.T) {
	if got := TripID("fcdef276f4e9887f2beab", 1234); got != "fcdef276f4e9-000001234" {
		t.Fatal(got)
	}
}
