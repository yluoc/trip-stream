package tlc

import (
	"math"
	"time"
)

const (
	UberLicense = "HV0003"

	metresPerMile = 1609.344

	// MaxTripSpan bounds request→dropoff. Jan/Feb 2025 Uber rows: p99.999 is 3.8 h,
	// and the few beyond 4 h are mostly meters left running. It also bounds how long
	// the replayer holds a trip's future events in memory.
	MaxTripSpan = 4 * time.Hour
	// Average speed over the whole trip. p99.999 is 60 mph; NYC-area limits top out
	// at 65 mph, so anything averaging above 80 mph is a bad distance or bad time.
	maxMPH = 80.0
	// base_passenger_fare in [$1, $500]. Below $1 are zero/negative adjustment rows
	// (p0.1 is $4.41). The longest legitimate trips (~100 mi) cost ~$300; p99.99 is $336.
	minFareCents = 100
	maxFareCents = 50_000

	maxZoneID = 265 // 264 "Unknown" and 265 "Outside of NYC" are kept; the API decides how to show them
)

// Trip is one cleaned Uber trip. All instants are UTC; money is cents.
type Trip struct {
	ID          string
	RequestTime time.Time
	// OnSceneTime is zero when the arrival time is unknown or lies outside
	// [request, pickup]; such trips get no DriverArrived event.
	OnSceneTime time.Time
	PickupTime  time.Time
	DropoffTime time.Time
	PickupZone  int32
	DropoffZone int32
	DistanceM   int32
	TripTimeS   int32
	Fare        Fare
	// SharedRequest is nil when TLC left shared_request_flag empty or not Y/N.
	SharedRequest *bool
}

type Fare struct {
	BasePassengerCents       int64
	TollsCents               int64
	BCFCents                 int64
	SalesTaxCents            int64
	CongestionSurchargeCents int64
	AirportFeeCents          int64
	TipsCents                int64
	DriverPayCents           int64
	CBDCongestionFeeCents    int64
}

// Reason says why a row was not kept. Rules are checked in declaration order and
// the first one that fails is counted.
type Reason int

const (
	Kept Reason = iota
	NotUber
	MissingField
	BadZone
	NonPositiveMiles
	NonPositiveTime
	DropoffBeforePickup
	PickupBeforeRequest
	TooLong
	ImplausibleSpeed
	FareOutOfRange
	numReasons
)

var reasonNames = [numReasons]string{
	"kept", "not_uber", "missing_field", "bad_zone", "nonpositive_miles", "nonpositive_time",
	"dropoff_before_pickup", "pickup_before_request", "too_long", "implausible_speed", "fare_out_of_range",
}

func (r Reason) String() string { return reasonNames[r] }

// rawRow mirrors the HVFHV Parquet columns we read. Pointers because every column
// is optional in the files.
type rawRow struct {
	License       *string  `parquet:"hvfhs_license_num"`
	Request       *int64   `parquet:"request_datetime"`
	OnScene       *int64   `parquet:"on_scene_datetime"`
	Pickup        *int64   `parquet:"pickup_datetime"`
	Dropoff       *int64   `parquet:"dropoff_datetime"`
	PULocationID  *int32   `parquet:"PULocationID"`
	DOLocationID  *int32   `parquet:"DOLocationID"`
	TripMiles     *float64 `parquet:"trip_miles"`
	TripTime      *int64   `parquet:"trip_time"`
	BaseFare      *float64 `parquet:"base_passenger_fare"`
	Tolls         *float64 `parquet:"tolls"`
	BCF           *float64 `parquet:"bcf"`
	SalesTax      *float64 `parquet:"sales_tax"`
	Congestion    *float64 `parquet:"congestion_surcharge"`
	AirportFee    *float64 `parquet:"airport_fee"`
	Tips          *float64 `parquet:"tips"`
	DriverPay     *float64 `parquet:"driver_pay"`
	CBDCongestion *float64 `parquet:"cbd_congestion_fee"`
	SharedRequest *string  `parquet:"shared_request_flag"`
}

// clean maps a raw row to a Trip, or returns the first rule it breaks.
// A null fee column other than the base fare counts as 0.
func clean(r *rawRow) (Trip, Reason) {
	if r.License == nil || *r.License != UberLicense {
		return Trip{}, NotUber
	}
	if r.Request == nil || r.Pickup == nil || r.Dropoff == nil || r.PULocationID == nil ||
		r.DOLocationID == nil || r.TripMiles == nil || r.TripTime == nil || r.BaseFare == nil {
		return Trip{}, MissingField
	}
	if !validZone(*r.PULocationID) || !validZone(*r.DOLocationID) {
		return Trip{}, BadZone
	}
	if *r.TripMiles <= 0 {
		return Trip{}, NonPositiveMiles
	}
	if *r.TripTime <= 0 {
		return Trip{}, NonPositiveTime
	}
	t := Trip{
		RequestTime: LocalToUTC(*r.Request),
		PickupTime:  LocalToUTC(*r.Pickup),
		DropoffTime: LocalToUTC(*r.Dropoff),
		PickupZone:  *r.PULocationID,
		DropoffZone: *r.DOLocationID,
		DistanceM:   MilesToMetres(*r.TripMiles),
		TripTimeS:   int32(*r.TripTime),
		Fare: Fare{
			BasePassengerCents:       DollarsToCents(*r.BaseFare),
			TollsCents:               centsOrZero(r.Tolls),
			BCFCents:                 centsOrZero(r.BCF),
			SalesTaxCents:            centsOrZero(r.SalesTax),
			CongestionSurchargeCents: centsOrZero(r.Congestion),
			AirportFeeCents:          centsOrZero(r.AirportFee),
			TipsCents:                centsOrZero(r.Tips),
			DriverPayCents:           centsOrZero(r.DriverPay),
			CBDCongestionFeeCents:    centsOrZero(r.CBDCongestion),
		},
	}
	if t.DropoffTime.Before(t.PickupTime) {
		return Trip{}, DropoffBeforePickup
	}
	if t.PickupTime.Before(t.RequestTime) {
		return Trip{}, PickupBeforeRequest
	}
	if t.DropoffTime.Sub(t.RequestTime) > MaxTripSpan {
		return Trip{}, TooLong
	}
	if *r.TripMiles/(float64(*r.TripTime)/3600) > maxMPH {
		return Trip{}, ImplausibleSpeed
	}
	if t.Fare.BasePassengerCents < minFareCents || t.Fare.BasePassengerCents > maxFareCents {
		return Trip{}, FareOutOfRange
	}
	t.SharedRequest = yesNo(r.SharedRequest)
	if r.OnScene != nil {
		on := LocalToUTC(*r.OnScene)
		if !on.Before(t.RequestTime) && !on.After(t.PickupTime) {
			t.OnSceneTime = on
		}
	}
	return t, Kept
}

func yesNo(s *string) *bool {
	if s == nil || (*s != "Y" && *s != "N") {
		return nil
	}
	b := *s == "Y"
	return &b
}

func validZone(z int32) bool { return z >= 1 && z <= maxZoneID }

// MilesToMetres rounds half away from zero to whole metres.
func MilesToMetres(miles float64) int32 { return int32(math.Round(miles * metresPerMile)) }

// DollarsToCents rounds half away from zero. TLC fares have at most two decimals,
// so rounding only removes binary floating-point error (e.g. 18.21*100 = 1820.9999...).
func DollarsToCents(d float64) int64 { return int64(math.Round(d * 100)) }

func centsOrZero(d *float64) int64 {
	if d == nil {
		return 0
	}
	return DollarsToCents(*d)
}
