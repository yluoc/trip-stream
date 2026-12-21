// Package replay turns request-ordered trips into an event-time-ordered event
// stream, optionally injects disorder, and paces it against the wall clock.
package replay

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/yluoc/tripstream/producer/internal/events"
	"github.com/yluoc/tripstream/producer/internal/tlc"
)

var replayLag = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "tripstream_replay_lag_seconds",
	Help: "How far the replay position trails the replay clock (wall time × speed). 0 when unpaced.",
})

var replayClock = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "tripstream_replay_clock_seconds",
	Help: "The replay clock as Unix time: event time the replay has reached (wall time × speed when paced, the newest send position when not). Freshness and watermark lag are measured against it.",
})

// Options. Delays are in event time: a delayed event is sent once the stream
// reaches event_time + delay, so with Speed > 0 it also arrives that much later in
// wall time divided by Speed.
type Options struct {
	Speed float64 // replay seconds per wall second; 0 means as fast as possible

	DisorderFrac float64       // fraction delayed by U(0, DisorderMax]: out of order but on time
	DisorderMax  time.Duration //
	LateFrac     float64       // fraction delayed by LateBy + U(0, DisorderMax]: past the lateness threshold
	LateBy       time.Duration //
	DupFrac      float64       // fraction sent a second time, U[0, DisorderMax] after the first copy
	Seed         uint64

	// Only trips requested in [From, To) are replayed; zero means unbounded.
	From, To time.Time
}

// DefaultDisorder is the disorder profile every "default disorder" run uses:
// `-default-disorder`, the Flink lateness measurement, and the disordered fixture
// stream the Flink integration test replays. LateBy must stay above the Flink
// job's out-of-orderness bound + allowed lateness + window size (see DESIGN.md),
// so every late event is past the allowed lateness whichever window it falls in.
var DefaultDisorder = Options{
	DisorderFrac: 0.05,
	DisorderMax:  60 * time.Second,
	LateFrac:     0.002,
	LateBy:       15 * time.Minute,
	DupFrac:      0.005,
	Seed:         1,
}

func (o Options) Validate() error {
	for _, f := range []float64{o.DisorderFrac, o.LateFrac, o.DupFrac} {
		if f < 0 || f > 1 {
			return fmt.Errorf("fractions must be in [0,1]")
		}
	}
	if o.DisorderFrac+o.LateFrac > 1 {
		return errors.New("disorder and late fractions together exceed 1")
	}
	if o.DisorderFrac > 0 && o.DisorderMax <= 0 {
		return errors.New("disorder fraction set without a max delay")
	}
	if o.LateFrac > 0 && o.LateBy <= 0 {
		return errors.New("late fraction set without a lateness threshold")
	}
	if o.LateFrac > 0 && o.DisorderMax > o.LateBy {
		return errors.New("disorder max delay must not exceed the lateness threshold, or on-time disorder becomes late")
	}
	if !o.From.IsZero() && !o.To.IsZero() && !o.From.Before(o.To) {
		return errors.New("from must be before to")
	}
	if o.Speed < 0 {
		return errors.New("speed must be >= 0")
	}
	return nil
}

// Stats are what a run actually did.
type Stats struct {
	ByType     [4]int64 // distinct events derived, by events.Type
	Sent       int64    // records sent, duplicates included
	Delayed    int64
	Late       int64
	Duplicated int64
	// Observed on the sent stream: records whose event_time is below the highest
	// event_time already sent, and the largest such gap.
	OutOfOrder   int64
	MaxBehind    time.Duration
	FirstEvent   time.Time
	LastEvent    time.Time
	Trips        int64
	Files        []tlc.FileStats
	WallDuration time.Duration
}

func (s *Stats) Derived() int64 {
	var n int64
	for _, c := range s.ByType {
		n += c
	}
	return n
}

// Send receives each record in send order. dup is true for the second copy.
type Send func(e *events.TripEvent, dup bool) error

// Run reads files, derives events and passes them to send.
func Run(ctx context.Context, files []string, opts Options, send Send) (*Stats, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	r := &runner{opts: opts, send: send, ctx: ctx, rng: rand.New(rand.NewPCG(opts.Seed, 0x7472697073747265))}
	start := time.Now()
	fileStats, err := tlc.ReadTrips(files, func(t tlc.Trip) error {
		if (!opts.From.IsZero() && t.RequestTime.Before(opts.From)) || (!opts.To.IsZero() && !t.RequestTime.Before(opts.To)) {
			return nil
		}
		r.stats.Trips++
		// Every later trip is requested at or after t.RequestTime, so events strictly
		// before it are final. Equal times wait so ties sort by trip_id.
		if err := r.drainEvents(t.RequestTime, false); err != nil {
			return err
		}
		for _, e := range events.Derive(t) {
			heap.Push(&r.pending, e)
		}
		return nil
	})
	r.stats.Files = fileStats
	if err != nil {
		return &r.stats, err
	}
	if err := r.drainEvents(time.Time{}, true); err != nil {
		return &r.stats, err
	}
	if err := r.drainSends(time.Time{}, true); err != nil {
		return &r.stats, err
	}
	r.stats.WallDuration = time.Since(start)
	replayLag.Set(0)
	return &r.stats, nil
}

type runner struct {
	ctx     context.Context
	opts    Options
	send    Send
	rng     *rand.Rand
	pending eventHeap // derived, not yet scheduled; bounded by tlc.MaxTripSpan of trips
	sends   sendHeap  // scheduled, not yet sent; bounded by the largest injected delay
	seq     uint64
	stats   Stats

	maxSent   time.Time
	paceStart time.Time // first sendAt
	wallStart time.Time
}

func (r *runner) drainEvents(before time.Time, all bool) error {
	for len(r.pending) > 0 && (all || r.pending[0].EventTime.Before(before)) {
		e := heap.Pop(&r.pending).(events.TripEvent)
		r.stats.ByType[e.Type()]++
		r.schedule(e)
		// Sends due at or before this event's time can go: nothing scheduled later
		// can have an earlier sendAt, since delays are >= 0.
		if err := r.drainSends(e.EventTime, false); err != nil {
			return err
		}
	}
	return nil
}

// schedule draws disorder for one event. The draw order is fixed per event, so a
// seed gives the same stream every run.
func (r *runner) schedule(e events.TripEvent) {
	o := r.opts
	var delay time.Duration
	u := r.rng.Float64()
	switch {
	case u < o.DisorderFrac:
		delay = r.upTo(o.DisorderMax)
		r.stats.Delayed++
	case u < o.DisorderFrac+o.LateFrac:
		delay = o.LateBy + r.upTo(o.DisorderMax)
		if delay == o.LateBy {
			delay += time.Millisecond // strictly past the threshold
		}
		r.stats.Late++
	}
	sendAt := e.EventTime.Add(delay)
	r.push(e, sendAt, false)
	if r.rng.Float64() < o.DupFrac {
		r.stats.Duplicated++
		var extra time.Duration
		if o.DisorderMax > 0 {
			extra = time.Duration(r.rng.Int64N(int64(o.DisorderMax) + 1))
		}
		r.push(e, sendAt.Add(extra), true)
	}
}

// upTo draws from (0, d] at millisecond resolution, matching event_time precision.
func (r *runner) upTo(d time.Duration) time.Duration {
	ms := int64(d / time.Millisecond)
	if ms <= 0 {
		return 0
	}
	return time.Duration(r.rng.Int64N(ms)+1) * time.Millisecond
}

func (r *runner) push(e events.TripEvent, at time.Time, dup bool) {
	r.seq++
	heap.Push(&r.sends, scheduled{event: e, at: at, seq: r.seq, dup: dup})
}

func (r *runner) drainSends(upTo time.Time, all bool) error {
	for len(r.sends) > 0 && (all || !r.sends[0].at.After(upTo)) {
		s := heap.Pop(&r.sends).(scheduled)
		if err := r.pace(s.at); err != nil {
			return err
		}
		e := &s.event
		if e.EventTime.Before(r.maxSent) {
			r.stats.OutOfOrder++
			if b := r.maxSent.Sub(e.EventTime); b > r.stats.MaxBehind {
				r.stats.MaxBehind = b
			}
		} else {
			r.maxSent = e.EventTime
		}
		if r.stats.FirstEvent.IsZero() || e.EventTime.Before(r.stats.FirstEvent) {
			r.stats.FirstEvent = e.EventTime
		}
		if e.EventTime.After(r.stats.LastEvent) {
			r.stats.LastEvent = e.EventTime
		}
		r.stats.Sent++
		if err := r.send(e, s.dup); err != nil {
			return err
		}
	}
	return nil
}

// pace blocks until the replay clock reaches at. The replay clock starts at the
// first send time and advances Speed seconds per wall second.
func (r *runner) pace(at time.Time) error {
	if r.opts.Speed == 0 {
		setClock(at)
		return r.ctx.Err()
	}
	now := time.Now()
	if r.paceStart.IsZero() {
		r.paceStart, r.wallStart = at, now
	}
	clock := r.paceStart.Add(time.Duration(float64(now.Sub(r.wallStart)) * r.opts.Speed))
	if wait := at.Sub(clock); wait > 0 {
		replayLag.Set(0)
		t := time.NewTimer(time.Duration(float64(wait) / r.opts.Speed))
		defer t.Stop()
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-t.C:
		}
		setClock(at)
		return nil
	}
	setClock(clock)
	replayLag.Set(clock.Sub(at).Seconds())
	return r.ctx.Err()
}

func setClock(t time.Time) { replayClock.Set(float64(t.UnixMilli()) / 1000) }

type eventHeap []events.TripEvent

func (h eventHeap) Len() int           { return len(h) }
func (h eventHeap) Less(i, j int) bool { return events.Less(&h[i], &h[j]) }
func (h eventHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)        { *h = append(*h, x.(events.TripEvent)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

type scheduled struct {
	event events.TripEvent
	at    time.Time
	seq   uint64
	dup   bool
}

type sendHeap []scheduled

func (h sendHeap) Len() int { return len(h) }
func (h sendHeap) Less(i, j int) bool {
	if !h[i].at.Equal(h[j].at) {
		return h[i].at.Before(h[j].at)
	}
	return h[i].seq < h[j].seq
}
func (h sendHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *sendHeap) Push(x any)   { *h = append(*h, x.(scheduled)) }
func (h *sendHeap) Pop() any {
	old := *h
	s := old[len(old)-1]
	*h = old[:len(old)-1]
	return s
}
