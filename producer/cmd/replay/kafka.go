package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/yluoc/tripstream/producer/internal/events"
)

var (
	sentTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tripstream_replay_events_sent_total",
		Help: "Records acknowledged by Kafka, by event type; duplicates included.",
	}, []string{"type"})
	sendLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "tripstream_replay_send_latency_seconds",
		Help:    "Produce call to broker acknowledgement.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
	})
	inFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tripstream_replay_in_flight_records",
		Help: "Records produced but not yet acknowledged.",
	})
)

type kafkaConfig struct {
	brokers, registry, topic, schemaFile string
}

type kafkaProducer struct {
	client *kgo.Client
	serde  sr.Serde
	typeLV [4]prometheus.Counter

	mu       sync.Mutex
	firstErr error
}

func newKafkaProducer(ctx context.Context, cfg kafkaConfig) (*kafkaProducer, error) {
	text, err := os.ReadFile(cfg.schemaFile)
	if err != nil {
		return nil, err
	}
	schema, err := events.ParseSchema(string(text))
	if err != nil {
		return nil, err
	}
	reg, err := sr.NewClient(sr.URLs(cfg.registry))
	if err != nil {
		return nil, err
	}
	// Look the schema up, never register it: registration is `make schemas-register`,
	// so a producer can't push an unreviewed schema change.
	ss, err := reg.LookupSchema(ctx, events.Subject, sr.Schema{Schema: string(text), Type: sr.TypeAvro})
	if err != nil {
		return nil, fmt.Errorf("schema %s is not registered under %s (run make schemas-register): %w", cfg.schemaFile, events.Subject, err)
	}
	p := &kafkaProducer{}
	p.serde.Register(ss.ID, events.TripEvent{},
		sr.EncodeFn(func(v any) ([]byte, error) { return avro.Marshal(schema, v) }),
		sr.DecodeFn(func(b []byte, v any) error { return avro.Unmarshal(schema, b, v) }))
	for _, t := range events.Types() {
		p.typeLV[t] = sentTotal.WithLabelValues(t.String())
	}
	p.client, err = kgo.NewClient(
		kgo.SeedBrokers(splitList(cfg.brokers)...),
		kgo.DefaultProduceTopic(cfg.topic),
		// Idempotent writes are franz-go's default and require acks=all; both are
		// stated so a later edit can't silently drop either.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		return nil, err
	}
	if err := p.client.Ping(ctx); err != nil {
		p.client.Close()
		return nil, fmt.Errorf("kafka: %w", err)
	}
	return p, nil
}

func (p *kafkaProducer) send(e *events.TripEvent, _ bool) error {
	if err := p.err(); err != nil {
		return err
	}
	val, err := p.serde.Encode(*e)
	if err != nil {
		return err
	}
	typ := e.Type()
	rec := &kgo.Record{
		Key:   []byte(e.TripID),
		Value: val,
		// Send time, not event time: downstream latency is measured from it.
		Timestamp: time.Now(),
	}
	inFlight.Inc()
	start := time.Now()
	p.client.Produce(context.Background(), rec, func(_ *kgo.Record, err error) {
		inFlight.Dec()
		if err != nil {
			p.setErr(err)
			return
		}
		sendLatency.Observe(time.Since(start).Seconds())
		p.typeLV[typ].Inc()
	})
	return nil
}

func (p *kafkaProducer) flush(ctx context.Context) error {
	if err := p.client.Flush(ctx); err != nil {
		return err
	}
	return p.err()
}

func (p *kafkaProducer) close() { p.client.Close() }

func (p *kafkaProducer) setErr(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.firstErr == nil {
		p.firstErr = fmt.Errorf("produce: %w", err)
	}
}

func (p *kafkaProducer) err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.firstErr
}
