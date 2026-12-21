//go:build integration

package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/yluoc/tripstream/producer/internal/events"
)

const (
	schemaPath = "../../../schemas/trip_event.avsc"
	fixture    = "../../internal/tlc/testdata/fixture.parquet"
	golden     = "../../internal/tlc/testdata/events.golden.jsonl"
)

// Replays the fixture with disorder off into a real Redpanda, consumes every
// record, decodes it through the registry and compares with the golden file.
func TestIntegrationReplayMatchesGolden(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	testcontainers.CleanupContainer(t, rp)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := rp.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := rp.SchemaRegistryAddress(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Same topic shape and registration as `make topic` / `make schemas-register`.
	admCl, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer admCl.Close()
	if _, err := kadm.NewClient(admCl).CreateTopic(ctx, 12, 1, nil, "trip-events"); err != nil {
		t.Fatal(err)
	}
	text, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := sr.NewClient(sr.URLs(registry))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.CreateSchema(ctx, events.Subject, sr.Schema{Schema: string(text), Type: sr.TypeAvro}); err != nil {
		t.Fatal(err)
	}

	before := time.Now()
	err = run([]string{"-brokers", broker, "-registry", registry, "-schema", schemaPath, "-metrics-addr", "", fixture}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}

	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	wantN := bytes.Count(want, []byte("\n"))

	cons, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics("trip-events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()

	var serde sr.Serde
	var got []events.TripEvent
	lastInPartition := map[string]events.TripEvent{}
	for len(got) < wantN {
		fetches := cons.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("after %d of %d records: %v", len(got), wantN, err)
		}
		for _, r := range fetches.Records() {
			var e events.TripEvent
			if err := decode(ctx, reg, &serde, r.Value, &e); err != nil {
				t.Fatal(err)
			}
			e.EventTime = e.EventTime.UTC()
			if p, ok := e.Payload.(events.TripStarted); ok {
				p.RequestTime = p.RequestTime.UTC()
				e.Payload = p
			}
			if string(r.Key) != e.TripID {
				t.Fatalf("key %q, trip_id %q", r.Key, e.TripID)
			}
			if r.Timestamp.Before(before.Add(-time.Second)) {
				t.Fatalf("record timestamp %s is not the send time", r.Timestamp)
			}
			if prev, ok := lastInPartition[e.TripID]; ok && events.Less(&e, &prev) {
				t.Fatalf("trip %s out of order within its partition", e.TripID)
			}
			lastInPartition[e.TripID] = e
			got = append(got, e)
		}
	}

	sort.Slice(got, func(i, j int) bool { return events.Less(&got[i], &got[j]) })
	var buf bytes.Buffer
	for i := range got {
		b, err := events.GoldenJSON(&got[i])
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("consumed events differ from golden (%d records consumed, %d expected)", len(got), wantN)
	}
}

// decode resolves each schema id through the registry, as a real consumer would.
func decode(ctx context.Context, reg *sr.Client, serde *sr.Serde, b []byte, v *events.TripEvent) error {
	err := serde.Decode(b, v)
	if err == nil {
		return nil
	}
	id, _, herr := (&sr.ConfluentHeader{}).DecodeID(b)
	if herr != nil {
		return herr
	}
	s, err := reg.SchemaByID(ctx, id)
	if err != nil {
		return err
	}
	schema, err := avro.Parse(s.Schema)
	if err != nil {
		return err
	}
	serde.Register(id, events.TripEvent{}, sr.DecodeFn(func(b []byte, v any) error { return avro.Unmarshal(schema, b, v) }))
	return serde.Decode(b, v)
}
