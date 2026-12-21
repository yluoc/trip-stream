// Command lateness reads a topic from the start to its current end and reports,
// per partition, how far each record's event_time trails the highest event_time
// already read from that partition. That is the disorder a per-split watermark
// sees, so it is what the Flink out-of-orderness bound has to cover.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/yluoc/tripstream/producer/internal/events"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092", "Kafka seed broker")
	registry := flag.String("registry", "http://localhost:18081", "schema registry URL")
	topic := flag.String("topic", "trip-events", "topic to measure")
	flag.Parse()
	if err := run(context.Background(), *brokers, *registry, *topic, os.Stdout); err != nil {
		slog.Error("lateness", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, brokers, registry, topic string, w io.Writer) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	remaining := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			remaining[o.Partition] = o.Offset
		}
	})
	reg, err := sr.NewClient(sr.URLs(registry))
	if err != nil {
		return err
	}
	dec := events.NewDecoder(reg)

	maxSeen := map[int32]time.Time{}
	var behind []time.Duration // only records that trail; the rest are 0
	var total int64
	for len(remaining) > 0 {
		fs := cl.PollFetches(ctx)
		if err := fs.Err(); err != nil {
			return err
		}
		for _, r := range fs.Records() {
			end, ok := remaining[r.Partition]
			if !ok {
				continue
			}
			e, err := dec.Decode(ctx, r.Value)
			if err != nil {
				return err
			}
			total++
			if m := maxSeen[r.Partition]; e.EventTime.Before(m) {
				behind = append(behind, m.Sub(e.EventTime))
			} else {
				maxSeen[r.Partition] = e.EventTime
			}
			if r.Offset+1 >= end {
				delete(remaining, r.Partition)
			}
		}
	}

	slices.Sort(behind)
	fmt.Fprintf(w, "topic %s: %d records, %d (%.4f%%) behind their partition's max event_time\n",
		topic, total, len(behind), 100*float64(len(behind))/float64(max(total, 1)))
	q := func(p float64) time.Duration {
		// Quantile over all records: the first total-len(behind) are 0.
		i := int64(p*float64(total)+0.5) - 1 - (total - int64(len(behind)))
		if i < 0 || len(behind) == 0 {
			return 0
		}
		return behind[min(i, int64(len(behind)-1))]
	}
	for _, p := range []float64{0.5, 0.9, 0.99, 0.995, 0.999, 0.9999} {
		fmt.Fprintf(w, "  p%-7g %s\n", p*100, q(p))
	}
	if len(behind) > 0 {
		fmt.Fprintf(w, "  max      %s\n", behind[len(behind)-1])
	}
	for _, th := range []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute} {
		i, _ := slices.BinarySearch(behind, th+1)
		fmt.Fprintf(w, "  > %-6s %d\n", th, len(behind)-i)
	}
	return nil
}
