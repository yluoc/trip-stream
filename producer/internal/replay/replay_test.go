package replay

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/yluoc/tripstream/producer/internal/events"
)

var update = flag.Bool("update", false, "rewrite the golden events file")

const (
	fixture    = "../tlc/testdata/fixture.parquet"
	golden     = "../tlc/testdata/events.golden.jsonl"
	disordered = "../tlc/testdata/events.disordered.jsonl"
)

func runCollect(t *testing.T, opts Options) (*Stats, []events.TripEvent, []byte) {
	t.Helper()
	var sent []events.TripEvent
	var out bytes.Buffer
	stats, err := Run(context.Background(), []string{fixture}, opts, func(e *events.TripEvent, dup bool) error {
		sent = append(sent, *e)
		b, err := events.GoldenJSON(e)
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "%t %s\n", dup, b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return stats, sent, out.Bytes()
}

func TestGolden(t *testing.T) {
	checkGolden(t, golden, Options{})
}

// The fixture as sent with DefaultDisorder, duplicates included, in send order.
// The Flink integration test produces exactly these records, in this order.
func TestDisorderedGolden(t *testing.T) {
	checkGolden(t, disordered, DefaultDisorder)
}

func checkGolden(t *testing.T, path string, opts Options) {
	t.Helper()
	_, sent, _ := runCollect(t, opts)
	var buf bytes.Buffer
	for i := range sent {
		b, err := events.GoldenJSON(&sent[i])
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if *update {
		if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("stream differs from %s; if the change is intended, run make golden", path)
	}
}

func TestDayFilter(t *testing.T) {
	from := time.Date(2025, 1, 15, 13, 1, 0, 0, time.UTC)
	stats, sent, _ := runCollect(t, Options{From: from, To: from.Add(time.Minute)})
	all, _, _ := runCollect(t, Options{})
	if stats.Trips == 0 || stats.Trips >= all.Trips {
		t.Fatalf("filtered %d trips of %d", stats.Trips, all.Trips)
	}
	for _, e := range sent {
		if e.Type() == events.Requested && (e.EventTime.Before(from) || !e.EventTime.Before(from.Add(time.Minute))) {
			t.Fatalf("request at %s outside the window", e.EventTime)
		}
	}
}

func TestDefaultDisorderIsValid(t *testing.T) {
	if err := DefaultDisorder.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestNoDisorderIsOrdered(t *testing.T) {
	stats, sent, _ := runCollect(t, Options{})
	for i := 1; i < len(sent); i++ {
		if events.Less(&sent[i], &sent[i-1]) {
			t.Fatalf("event %d (%s %s) sent before %d (%s %s) out of order",
				i-1, sent[i-1].EventID, sent[i-1].EventTime, i, sent[i].EventID, sent[i].EventTime)
		}
	}
	if stats.OutOfOrder != 0 || stats.Sent != stats.Derived() || stats.Delayed+stats.Late+stats.Duplicated != 0 {
		t.Fatalf("unexpected stats %+v", stats)
	}
	seen := map[string]bool{}
	for _, e := range sent {
		if seen[e.EventID] {
			t.Fatalf("duplicate %s with disorder off", e.EventID)
		}
		seen[e.EventID] = true
	}
}

// Achieved rates must sit within 5 binomial standard deviations of the
// configured ones, delays must respect their bounds, and the same seed must
// reproduce the run byte for byte.
func TestDisorderProperties(t *testing.T) {
	gen := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 8; i++ {
		lateBy := time.Duration(1+gen.IntN(15)) * time.Minute
		opts := Options{
			DisorderFrac: gen.Float64() * 0.3,
			DisorderMax:  time.Duration(1+gen.IntN(int(lateBy/time.Second))) * time.Second,
			LateFrac:     gen.Float64() * 0.1,
			LateBy:       lateBy,
			DupFrac:      gen.Float64() * 0.1,
			Seed:         gen.Uint64(),
		}
		t.Run(fmt.Sprintf("%+v", opts), func(t *testing.T) {
			stats, sent, out := runCollect(t, opts)
			n := float64(stats.Derived())
			check := func(name string, got int64, want float64) {
				tol := 5*math.Sqrt(want*(1-want)/n) + 1/n
				if r := float64(got) / n; math.Abs(r-want) > tol {
					t.Errorf("%s rate %.4f, configured %.4f, tolerance %.4f", name, r, want, tol)
				}
			}
			check("disorder", stats.Delayed, opts.DisorderFrac)
			check("late", stats.Late, opts.LateFrac)
			check("dup", stats.Duplicated, opts.DupFrac)
			if stats.Sent != stats.Derived()+stats.Duplicated || int64(len(sent)) != stats.Sent {
				t.Errorf("sent %d, derived %d, duplicated %d", stats.Sent, stats.Derived(), stats.Duplicated)
			}
			// A record can trail the max sent event time by at most its own delay
			// plus the duplicate's extra delay.
			if bound := opts.LateBy + 2*opts.DisorderMax; stats.MaxBehind > bound {
				t.Errorf("max behind %s exceeds %s", stats.MaxBehind, bound)
			}
			_, _, again := runCollect(t, opts)
			if !bytes.Equal(out, again) {
				t.Error("same seed produced a different stream")
			}
			opts.Seed++
			if _, _, other := runCollect(t, opts); bytes.Equal(out, other) && opts.DisorderFrac+opts.LateFrac+opts.DupFrac > 0.01 {
				t.Error("different seed produced an identical stream")
			}
		})
	}
}

func TestOnTimeDisorderStaysWithinBound(t *testing.T) {
	opts := Options{DisorderFrac: 0.2, DisorderMax: 30 * time.Second, Seed: 7}
	stats, _, _ := runCollect(t, opts)
	if stats.OutOfOrder == 0 {
		t.Fatal("expected some out-of-order records")
	}
	if stats.MaxBehind > opts.DisorderMax {
		t.Fatalf("on-time disorder trailed by %s, more than %s", stats.MaxBehind, opts.DisorderMax)
	}
}

func TestValidate(t *testing.T) {
	bad := []Options{
		{DisorderFrac: 0.1},
		{LateFrac: 0.1},
		{DisorderFrac: 0.6, DisorderMax: time.Second, LateFrac: 0.5, LateBy: time.Minute},
		{LateFrac: 0.1, LateBy: time.Minute, DisorderMax: 2 * time.Minute},
		{DupFrac: 1.5},
		{Speed: -1},
	}
	for _, o := range bad {
		if o.Validate() == nil {
			t.Errorf("%+v accepted", o)
		}
	}
}

func TestPacing(t *testing.T) {
	// The fixture spans roughly two hours of event time; at 20000x that is well under a second.
	start := time.Now()
	stats, _, _ := runCollect(t, Options{Speed: 20000})
	span := stats.LastEvent.Sub(stats.FirstEvent)
	min := time.Duration(float64(span) / 20000 * 0.9)
	if took := time.Since(start); took < min {
		t.Fatalf("paced run of %s event time took %s, want at least %s", span, took, min)
	}
}
