# tripstream

A streaming and batch pipeline over NYC TLC High Volume For-Hire Vehicle trip records (Uber rows only). So far, `producer/` reads the monthly Parquet files, derives trip lifecycle events (TripRequested, DriverArrived, TripStarted, TripCompleted) and replays them into Redpanda in event-time order. Replay speed is configurable, and seeded disorder, lateness and duplicates can be injected.

Requires Go (version in `producer/go.mod`) and Docker.

```sh
make tlc-data MONTHS=2025-01,2025-02          # download into data/tlc/ and check tlc-data.lock
make up topic schemas-register                # Redpanda, the trip-events topic, the Avro schema
make replay MONTHS=2025-01 SPEED=60           # 60x real time; SPEED=0 is as fast as possible
make replay MONTHS=2025-01 REPLAY_ARGS="-disorder-frac 0.05 -disorder-max 30s -late-frac 0.005 -late-by 5m -dup-frac 0.005 -seed 1"
make lint test test-integration
```

Replay metrics are served on `:9464/metrics`. Cleaning counts per month: `bench/results/tlc/cleaning.txt`.

Data: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), HVFHV 2025-01 and 2025-02, Uber (HV0003) rows only.
