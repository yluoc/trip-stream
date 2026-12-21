package tlc

import (
	"time"
	_ "time/tzdata" // the replay image has no zoneinfo; embed it so conversion never depends on the host
)

var newYork = mustLoad("America/New_York")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// LocalToUTC converts a TLC naive America/New_York wall time, given as Parquet
// TIMESTAMP(isAdjustedToUTC=false) microseconds, to a UTC instant.
//
// The rule matches java.time.ZonedDateTime.ofLocal with no preferred offset,
// so the Spark bootstrap job gets the same instants:
//   - overlap (fall back, 01:00-02:00 occurs twice): the earlier instant, i.e. the
//     offset in force before the transition;
//   - gap (spring forward, 02:00-03:00 does not exist): shift forward by the gap
//     length, i.e. read the wall time with the offset in force before the transition.
//
// Go's time.Date leaves both cases unspecified, so it is not used here.
func LocalToUTC(wallMicros int64) time.Time {
	secs := floorDiv(wallMicros, 1_000_000)
	micros := wallMicros - secs*1_000_000
	// NYC transitions are months apart, so a day either side brackets at most one.
	before := offsetAt(secs - 86400)
	after := offsetAt(secs + 86400)
	utc := secs - before
	for _, off := range []int64{before, after} {
		if offsetAt(secs-off) == off {
			utc = secs - off
			break
		}
	}
	return time.Unix(utc, micros*1000).UTC()
}

func offsetAt(unixSecs int64) int64 {
	_, off := time.Unix(unixSecs, 0).In(newYork).Zone()
	return int64(off)
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}
