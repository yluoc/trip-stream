// Command fixture cuts a small Parquet file out of a TLC month: every row, of any
// licensee, whose request_datetime falls in [from, to) local time, in file order and
// with the source schema unchanged.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/parquet-go/parquet-go"
)

func main() {
	src := flag.String("src", "", "source TLC Parquet file")
	out := flag.String("out", "", "output Parquet file")
	from := flag.String("from", "", "naive local start, 2006-01-02T15:04:05")
	to := flag.String("to", "", "naive local end (exclusive)")
	maxRows := flag.Int("max-rows", 2000, "fail if the window holds more rows")
	flag.Parse()
	if err := run(*src, *out, *from, *to, *maxRows); err != nil {
		slog.Error("fixture", "err", err)
		os.Exit(1)
	}
}

func run(src, out, fromS, toS string, maxRows int) error {
	// The column holds naive wall-clock micros, so parse the bounds as if UTC.
	from, err := time.Parse("2006-01-02T15:04:05", fromS)
	if err != nil {
		return err
	}
	to, err := time.Parse("2006-01-02T15:04:05", toS)
	if err != nil {
		return err
	}
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return err
	}
	col, ok := pf.Schema().Lookup("request_datetime")
	if !ok {
		return errors.New("no request_datetime column")
	}
	var keep []parquet.Row
	r := parquet.NewReader(pf)
	defer r.Close()
	buf := make([]parquet.Row, 4096)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			v := row[col.ColumnIndex]
			if v.IsNull() {
				continue
			}
			us := v.Int64()
			if us >= from.UnixMicro() && us < to.UnixMicro() {
				keep = append(keep, row.Clone())
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if len(keep) > maxRows {
		return fmt.Errorf("window holds %d rows, more than %d; narrow it", len(keep), maxRows)
	}
	o, err := os.Create(out)
	if err != nil {
		return err
	}
	w := parquet.NewWriter(o, pf.Schema(), parquet.Compression(&parquet.Zstd))
	if _, err := w.WriteRows(keep); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	if err := o.Close(); err != nil {
		return err
	}
	slog.Info("fixture written", "rows", len(keep), "out", out)
	return nil
}
