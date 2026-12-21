// Command replay streams TLC HVFHV trips into Kafka as trip lifecycle events in
// event-time order, at a chosen speed, with optional seeded disorder.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/yluoc/tripstream/producer/internal/events"
	"github.com/yluoc/tripstream/producer/internal/replay"
	"github.com/yluoc/tripstream/producer/internal/tlc"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(os.Args[1:], os.Stdout); err != nil {
		slog.Error("replay failed", "err", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	var (
		cfg         kafkaConfig
		opts        replay.Options
		dryRun      = fs.Bool("dry-run", false, "derive and count events without Kafka")
		defaultDis  = fs.Bool("default-disorder", false, "use replay.DefaultDisorder; overrides the individual disorder flags")
		day         = fs.String("day", "", "replay only trips requested on this UTC day (YYYY-MM-DD)")
		metricsAddr = fs.String("metrics-addr", ":9464", "Prometheus /metrics listen address (IPv4); empty disables")
	)
	fs.StringVar(&cfg.brokers, "brokers", "localhost:19092", "comma-separated Kafka seed brokers")
	fs.StringVar(&cfg.registry, "registry", "http://localhost:18081", "schema registry URL")
	fs.StringVar(&cfg.topic, "topic", "trip-events", "topic")
	fs.StringVar(&cfg.schemaFile, "schema", "schemas/trip_event.avsc", "Avro schema file; must already be registered")
	fs.Float64Var(&opts.Speed, "speed", 0, "replay seconds per wall second (1 = real time); 0 = as fast as possible")
	fs.Float64Var(&opts.DisorderFrac, "disorder-frac", 0, "fraction of events delayed by up to -disorder-max")
	fs.DurationVar(&opts.DisorderMax, "disorder-max", 0, "max on-time delay (event time)")
	fs.Float64Var(&opts.LateFrac, "late-frac", 0, "fraction of events delayed past -late-by")
	fs.DurationVar(&opts.LateBy, "late-by", 0, "lateness threshold late events are pushed past (event time)")
	fs.Float64Var(&opts.DupFrac, "dup-frac", 0, "fraction of events sent twice")
	fs.Uint64Var(&opts.Seed, "seed", 1, "disorder seed")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: replay [flags] fhvhv_tripdata_YYYY-MM.parquet...")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *defaultDis {
		speed := opts.Speed
		opts = replay.DefaultDisorder
		opts.Speed = speed
	}
	if *day != "" {
		d, err := time.Parse(time.DateOnly, *day)
		if err != nil {
			return fmt.Errorf("-day: %w", err)
		}
		opts.From, opts.To = d, d.AddDate(0, 0, 1)
	}
	files := fs.Args()
	if len(files) == 0 {
		fs.Usage()
		return errors.New("no input files")
	}
	if err := opts.Validate(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *metricsAddr != "" {
		// tcp4: Go's "tcp" opens a dual-stack socket, and Docker Desktop forwards a WSL
		// listener to containers (Prometheus) only when it is an IPv4 socket.
		ln, err := net.Listen("tcp4", *metricsAddr)
		if err != nil {
			return err
		}
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()
	}

	send := func(*events.TripEvent, bool) error { return nil }
	var producer *kafkaProducer
	if !*dryRun {
		var err error
		producer, err = newKafkaProducer(ctx, cfg)
		if err != nil {
			return err
		}
		defer producer.close()
		send = producer.send
	}

	slog.Info("replay starting", "files", files, "speed", opts.Speed, "dry_run", *dryRun)
	stats, err := replay.Run(ctx, files, opts, send)
	if err == nil && producer != nil {
		err = producer.flush(ctx)
	}
	if stats != nil {
		writeSummary(stdout, stats, opts)
	}
	return err
}

func writeSummary(w io.Writer, s *replay.Stats, o replay.Options) {
	for _, f := range s.Files {
		fmt.Fprintf(w, "file %s sha256=%s rows=%d\n", f.File, f.SHA256, f.Rows)
		for _, r := range tlc.Reasons() {
			fmt.Fprintf(w, "  %-22s %10d  %6.3f%%\n", r, f.Count(r), pct(f.Count(r), f.Rows))
		}
		kept := f.Count(tlc.Kept)
		fmt.Fprintf(w, "  kept trips without DriverArrived: on_scene null %d, on_scene outside [request, pickup] %d (%.3f%% of kept)\n",
			f.ArrivalUnknown, f.ArrivalOutOfSpan, pct(f.ArrivalUnknown+f.ArrivalOutOfSpan, kept))
	}
	fmt.Fprintf(w, "trips %d, events %d, event time %s .. %s\n", s.Trips, s.Derived(),
		s.FirstEvent.Format(time.RFC3339), s.LastEvent.Format(time.RFC3339))
	for _, t := range events.Types() {
		fmt.Fprintf(w, "  %-14s %10d\n", t, s.ByType[t])
	}
	n := s.Derived()
	fmt.Fprintf(w, "sent %d records in %s (%.0f/s)\n", s.Sent, s.WallDuration.Round(time.Millisecond),
		float64(s.Sent)/max(s.WallDuration.Seconds(), 1e-9))
	fmt.Fprintf(w, "disorder: delayed %.4f (configured %.4f), late %.4f (configured %.4f), duplicated %.4f (configured %.4f)\n",
		ratio(s.Delayed, n), o.DisorderFrac, ratio(s.Late, n), o.LateFrac, ratio(s.Duplicated, n), o.DupFrac)
	fmt.Fprintf(w, "observed: out-of-order records %.4f of sent, max behind %s\n", ratio(s.OutOfOrder, s.Sent), s.MaxBehind)
}

func ratio(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func pct(a, b int64) float64 { return 100 * ratio(a, b) }

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
