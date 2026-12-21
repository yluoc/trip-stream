package tlc

import (
	"container/heap"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/parquet-go/parquet-go"
)

// ReorderBound is how far back in request time a row may appear after a later
// row. The files are not in request order: the worst back-step measured is 3.8 h
// (2025-01) and 4.8 h (2025-02), including across the month boundary. Rows beyond
// the bound fail the read instead of being emitted out of order.
const ReorderBound = 8 * time.Hour

// FileStats are the cleaning counts for one file.
type FileStats struct {
	File             string
	SHA256           string
	Rows             int64
	ByReason         [numReasons]int64
	ArrivalUnknown   int64 // kept trips with no usable on_scene time
	ArrivalOutOfSpan int64 // kept trips whose on_scene was outside [request, pickup]
}

func (s *FileStats) Count(r Reason) int64 { return s.ByReason[r] }

// Reasons lists every reason in rule order.
func Reasons() []Reason {
	rs := make([]Reason, numReasons)
	for i := range rs {
		rs[i] = Reason(i)
	}
	return rs
}

// ReadTrips streams the cleaned Uber trips of the files, in the given order, to fn
// in (request_time, trip_id) order. Memory is bounded by ReorderBound worth of trips.
func ReadTrips(files []string, fn func(Trip) error) ([]FileStats, error) {
	var (
		pending  tripHeap
		maxSeen  time.Time
		lastOut  time.Time
		stats    []FileStats
		released = func(upTo time.Time) error {
			for len(pending) > 0 && !pending[0].RequestTime.After(upTo) {
				t := heap.Pop(&pending).(Trip)
				lastOut = t.RequestTime
				if err := fn(t); err != nil {
					return err
				}
			}
			return nil
		}
	)
	for _, path := range files {
		st, err := readFile(path, func(t Trip) error {
			if t.RequestTime.Before(lastOut) {
				return fmt.Errorf("trip %s requested at %s, after trips up to %s were emitted: file disorder exceeds ReorderBound %s",
					t.ID, t.RequestTime, lastOut, ReorderBound)
			}
			heap.Push(&pending, t)
			if t.RequestTime.After(maxSeen) {
				maxSeen = t.RequestTime
			}
			return released(maxSeen.Add(-ReorderBound))
		})
		stats = append(stats, st)
		if err != nil {
			return stats, fmt.Errorf("%s: %w", path, err)
		}
	}
	for len(pending) > 0 {
		if err := released(pending[0].RequestTime); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

func readFile(path string, fn func(Trip) error) (FileStats, error) {
	st := FileStats{File: filepath.Base(path)}
	sum, err := fileSHA256(path)
	if err != nil {
		return st, err
	}
	st.SHA256 = sum
	f, err := os.Open(path)
	if err != nil {
		return st, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return st, err
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return st, err
	}
	if err := checkSchema(pf.Schema()); err != nil {
		return st, err
	}
	r := parquet.NewGenericReader[rawRow](pf)
	defer r.Close()
	buf := make([]rawRow, 4096)
	for {
		n, err := r.Read(buf)
		for i := range buf[:n] {
			row := &buf[i]
			t, reason := clean(row)
			idx := st.Rows
			st.Rows++
			st.ByReason[reason]++
			if reason != Kept {
				continue
			}
			t.ID = TripID(sum, idx)
			if t.OnSceneTime.IsZero() {
				if row.OnScene == nil {
					st.ArrivalUnknown++
				} else {
					st.ArrivalOutOfSpan++
				}
			}
			if err := fn(t); err != nil {
				return st, err
			}
		}
		if errors.Is(err, io.EOF) {
			return st, nil
		}
		if err != nil {
			return st, err
		}
	}
}

// TripID is stable across reruns and engines: the first 12 hex digits of the
// source file's SHA-256 plus the row's 0-based index among all rows in the file.
func TripID(fileSHA256 string, rowIndex int64) string {
	return fmt.Sprintf("%s-%09d", fileSHA256[:12], rowIndex)
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// checkSchema rejects files whose column types differ from what rawRow assumes,
// so a TLC format change fails loudly instead of being silently converted.
func checkSchema(s *parquet.Schema) error {
	want := map[string]string{
		"hvfhs_license_num":    "BYTE_ARRAY",
		"request_datetime":     "INT64",
		"on_scene_datetime":    "INT64",
		"pickup_datetime":      "INT64",
		"dropoff_datetime":     "INT64",
		"PULocationID":         "INT32",
		"DOLocationID":         "INT32",
		"trip_miles":           "DOUBLE",
		"trip_time":            "INT64",
		"base_passenger_fare":  "DOUBLE",
		"tolls":                "DOUBLE",
		"bcf":                  "DOUBLE",
		"sales_tax":            "DOUBLE",
		"congestion_surcharge": "DOUBLE",
		"airport_fee":          "DOUBLE",
		"tips":                 "DOUBLE",
		"driver_pay":           "DOUBLE",
		"cbd_congestion_fee":   "DOUBLE",
	}
	for name, kind := range want {
		col, ok := s.Lookup(name)
		if !ok {
			return fmt.Errorf("column %s missing", name)
		}
		if got := col.Node.Type().Kind().String(); got != kind {
			return fmt.Errorf("column %s is %s, want %s", name, got, kind)
		}
		if kind == "INT64" && name != "trip_time" {
			if lt := col.Node.Type().LogicalType(); lt == nil || lt.String() != "TIMESTAMP(isAdjustedToUTC=false,unit=MICROS)" {
				return fmt.Errorf("column %s is not a naive microsecond timestamp", name)
			}
		}
	}
	return nil
}

type tripHeap []Trip

func (h tripHeap) Len() int { return len(h) }
func (h tripHeap) Less(i, j int) bool {
	if !h[i].RequestTime.Equal(h[j].RequestTime) {
		return h[i].RequestTime.Before(h[j].RequestTime)
	}
	return h[i].ID < h[j].ID
}
func (h tripHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *tripHeap) Push(x any)   { *h = append(*h, x.(Trip)) }
func (h *tripHeap) Pop() any {
	old := *h
	t := old[len(old)-1]
	*h = old[:len(old)-1]
	return t
}
