# Metric query semantics

What a correct answer is for common metric questions over the `metrics`
table, given how OTLP points are stored (PLAN step 10, RISKS R-08). Each
case has a fixture, its expected answer, and a reference SQL query that
computes it with the existing SQL API.

The fixtures and queries run as tests in
`crates/vraxelith-query/tests/metrics_semantics.rs`. The tests read the
queries from this file (the blocks marked `<!-- query: NAME -->`), so the
SQL shown here is the SQL that is tested. Query helpers built on these
definitions are PLAN step 23. Until then, these queries are the supported
way to get these answers.

Placeholders in the queries: `$metric` (metric name), and `$from`/`$to`
(window bounds in Unix nanoseconds).

## Contents

- [Terms](#terms)
- [Increase of a monotonic sum](#increase-of-a-monotonic-sum)
  - [Cumulative counter with a reset](#cumulative-counter-with-a-reset)
  - [Counter without start times](#counter-without-start-times)
  - [Delta series](#delta-series)
  - [Delta and cumulative mixed](#delta-and-cumulative-mixed)
  - [Gaps](#gaps)
  - [Duplicate timestamps and retries](#duplicate-timestamps-and-retries)
  - [Out-of-order points](#out-of-order-points)
  - [Overlapping writers](#overlapping-writers)
- [Latest value of a gauge and staleness](#latest-value-of-a-gauge-and-staleness)
- [Histogram aggregation](#histogram-aggregation)
  - [Bounds change within a run](#bounds-change-within-a-run)
- [Not covered yet](#not-covered-yet)

## Terms

- **Series:** one `series_id`. It covers resource, scope, metric name,
  point type, unit, temporality, monotonicity and point attributes
  ([data model](data-model.md#series-id)). Delta and cumulative points of
  the same metric are therefore always different series.
- **Run:** the points of one cumulative series that share a
  `start_timestamp`. A cumulative point's value is the total since its
  start time. A new start time means the counter restarted.
- **Point value:** `value_int` or `value_double`, whichever is set. Points
  with neither (no-recorded-value points) carry no value.
- **Attribution:** an increase is attributed to the timestamp of the point
  that reports it. There is no interpolation or extrapolation across the
  window edges (unlike Prometheus `increase`). A window `($from, $to]`
  contains the increases of the points with `$from < timestamp <= $to`.

## Increase of a monotonic sum

Question: how much did a counter grow in a window?

The increase reported by each point:

| Temporality | Point | Increase |
|---|---|---|
| Delta (1) | any | its value |
| Cumulative (2) | first of its run, start time known | its value (counted from 0 at its start time) |
| Cumulative (2) | first of its run, start time unknown (null) | 0 (no baseline; the answer is a lower bound) |
| Cumulative (2) | value >= previous point of its run | value - previous value |
| Cumulative (2) | value < previous point of its run | its value (a reset without a new start time) |

The previous point is the previous point of the run in timestamp order,
even if it lies before the window. The window's increase is the sum over
its points. Sums with unspecified temporality (0) and non-monotonic sums
are excluded: they have no defined increase.

Integer values (`value_int`) stay 64-bit integers through deduplication,
comparison and subtraction. A double cannot represent every integer above
2^53, so converting first would merge distinct values and lose increases.
The query therefore returns two columns:

- `increase_int` (`DECIMAL(38, 0)`): the exact increase reported by
  integer points compared with integer points. Values are widened before
  subtraction and summing, so a total beyond 64 bits (for example two
  delta points of 2^62, 2^63 in total) is still exact;
- `increase_double`: the increase reported by double points, and by points
  compared across the two kinds (a series that switches between integer
  and double values is compared as doubles).

The increase is `increase_int + increase_double`. That sum is a double,
so it is exact only below 2^53; read `increase_int` for exact integer
counters.

<!-- query: sum-increase -->
```sql
WITH points AS (
  SELECT DISTINCT series_id, temporality, start_timestamp, "timestamp",
         value_int AS vi, value_double AS vd
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'sum' AND is_monotonic
    AND temporality IN (1, 2)
    AND (value_int IS NOT NULL OR value_double IS NOT NULL)
    AND "timestamp" <= to_timestamp_nanos($to)
), steps AS (
  SELECT "timestamp", vi, vd,
         LAG(vi) OVER w AS prev_i,
         LAG(COALESCE(CAST(vi AS DOUBLE), vd)) OVER w AS prev_v,
         CASE
           WHEN temporality = 1 THEN 'own'
           WHEN LAG("timestamp") OVER w IS NULL AND start_timestamp IS NULL
             THEN 'none'
           WHEN LAG("timestamp") OVER w IS NULL THEN 'own'
           WHEN vi IS NOT NULL AND LAG(vi) OVER w IS NOT NULL
             THEN CASE WHEN vi < LAG(vi) OVER w THEN 'own' ELSE 'diff' END
           WHEN COALESCE(CAST(vi AS DOUBLE), vd)
                < LAG(COALESCE(CAST(vi AS DOUBLE), vd)) OVER w THEN 'own'
           ELSE 'diff'
         END AS mode
  FROM points
  WINDOW w AS (PARTITION BY series_id, start_timestamp
               ORDER BY "timestamp", vi, vd)
)
SELECT
  COALESCE(SUM(CASE
    WHEN vi IS NULL THEN NULL
    WHEN mode = 'own' THEN CAST(vi AS DECIMAL(38, 0))
    WHEN mode = 'diff' AND prev_i IS NOT NULL
      THEN CAST(vi AS DECIMAL(38, 0)) - CAST(prev_i AS DECIMAL(38, 0))
  END), 0) AS increase_int,
  COALESCE(SUM(CASE
    WHEN mode = 'own' AND vd IS NOT NULL THEN vd
    WHEN mode = 'diff' AND (vi IS NULL OR prev_i IS NULL)
      THEN COALESCE(CAST(vi AS DOUBLE), vd) - prev_v
  END), 0) AS increase_double
FROM steps
WHERE "timestamp" > to_timestamp_nanos($from)
```

Examples: two delta points of 2^62 give an `increase_int` of
9223372036854775808 (2^63), which a 64-bit sum would wrap to -2^63. A
cumulative integer counter at 9007199254740992 (2^53) and then
9007199254740993. Over a window that contains only the second point, the
increase is exactly **1** (`increase_int`); converted to doubles first,
both values are 2^53 and the increase would be 0. The two values at the
same timestamp are two distinct points, a
[conflict](#overlapping-writers).

### Cumulative counter with a reset

Fixture: metric `requests_total`, service `api`, cumulative and monotonic.
Times are seconds after `T`.

| Time | Start | Value | Increase |
|---|---|---|---|
| 10 | 0 | 10 | 10 (first point, start known) |
| 20 | 0 | 25 | 15 |
| 30 | 0 | 40 | 15 |
| 40 | 35 | 5 | 5 (new run: the process restarted at 35) |
| 50 | 35 | 12 | 7 |

Expected:

- Increase over `(T, T+60]`: **52**.
- Increase over `(T+20, T+40]`: **20**. The point at 30 uses the point
  at 20, outside the window, as its baseline.

Wrong answers this data invites:

- `max(value) - min(value)` = 40 - 5 = 35: ignores the reset.
- Last value minus first value = 12 - 10 = 2: ignores the reset.
- Prometheus-style increase (first point as baseline, reset detection,
  no extrapolation) = 42: it drops the 10 counted before the first
  point. With a known start time, that growth happened in the series'
  lifetime and is counted here.

### Counter without start times

Fixture: metric `requests_total`, service `legacy`, cumulative and
monotonic, with no start time (`start_time_unix_nano = 0`, stored as
null).

| Time | Value | Increase |
|---|---|---|
| 10 | 100 | 0 (no baseline) |
| 20 | 130 | 30 |
| 30 | 20 | 20 (the value decreased: a reset) |
| 40 | 50 | 30 |

Expected: increase over `(T, T+60]` is **80**. This is a lower bound: the
growth before the first point, and between the point at 20 and the
restart, is unknown.

### Delta series

Fixture: metric `requests_total`, service `worker`, delta and monotonic.

| Start | Time | Value |
|---|---|---|
| 0 | 10 | 3 |
| 10 | 20 | 4 |
| 20 | 30 | 5 |

Expected:

- Increase over `(T, T+60]`: **12**.
- Increase over `(T+20, T+40]`: **5**.

### Delta and cumulative mixed

Both fixtures above are stored under the same metric name, as happens
when two services export the same counter with different temporality
settings. Each series keeps its own temporality
([data model](data-model.md#series-id)), so the reference query adds
each series' increase.

Expected:

- Increase over `(T, T+60]`: 52 + 12 = **64**.
- Increase over `(T+20, T+40]`: 20 + 5 = **25**.

The plausible wrong answer is to sum the stored values:

<!-- query: naive-sum -->
```sql
SELECT SUM(COALESCE(CAST(value_int AS DOUBLE), value_double)) AS total
FROM metrics
WHERE metric_name = '$metric'
```

This returns **104**: 10 + 25 + 40 + 5 + 12 + 3 + 4 + 5. The cumulative
values are running totals, so adding them counts the same requests again
at every point.

To check whether a metric mixes temporalities before aggregating it:

<!-- query: temporalities -->
```sql
SELECT temporality, COUNT(DISTINCT series_id) AS series
FROM metrics
WHERE metric_name = '$metric'
GROUP BY temporality
ORDER BY temporality
```

For this fixture it returns two rows: `(1, 1)` and `(2, 1)`.

### Gaps

A gap is a missing point, for example a lost export.

- **Cumulative:** nothing is lost. The next point's value still includes
  the growth during the gap, and its increase is attributed to its own
  timestamp. If the process restarted during the gap, the growth between
  the last point before the gap and the restart is unknowable, and the
  answer is a lower bound.
- **Delta:** the gap's increase is lost. The answer is a lower bound, and
  the gaps can be listed: a delta point whose start time is after the
  previous point's time leaves the interval between them uncovered.

Fixture 1: the cumulative counter above without the point at 20.

- Increase over `(T, T+60]`: still **52**.
- Increase over `(T+20, T+40]`: **35**. The point at 30 now reports the
  growth from 10 to 40.

Fixture 2: the delta series above without the point at 20 (`(0, 10]: 3`,
`(20, 30]: 5`).

- Increase over `(T, T+60]`: **8**, a lower bound.
- The gap query lists one uncovered interval, `(T+10, T+20]`.

<!-- query: delta-gaps -->
```sql
WITH points AS (
  SELECT DISTINCT series_id, start_timestamp, "timestamp"
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'sum' AND temporality = 1
    AND start_timestamp IS NOT NULL
), steps AS (
  SELECT series_id, start_timestamp,
         LAG("timestamp") OVER (PARTITION BY series_id
                                ORDER BY "timestamp") AS prev_end
  FROM points
)
SELECT series_id, prev_end AS gap_from, start_timestamp AS gap_to
FROM steps
WHERE start_timestamp > prev_end
ORDER BY series_id, gap_from
```

### Duplicate timestamps and retries

OTLP delivery is at least once. A client that does not receive an
acknowledgement sends the same request again, and both copies are
stored. Identical points (same series, start time, time and value) are
therefore the same observation, and the reference queries count them
once (`SELECT DISTINCT`).

Fixture: both mixed-temporality fixtures, each request sent twice.

- Increase over `(T, T+60]`: still **64**.
- The naive sum doubles to **208**.

Two points with the same series, start time and time but different
values are a conflict: they cannot both be right. The answer is not
defined, and the [overlap query](#overlapping-writers) reports them.

### Out-of-order points

Points may arrive in any order, and are stored in arrival order. All
reference queries order by `timestamp`, so arrival order never changes
an answer. A point that arrives late changes the answer for its window
from then on: there is no watermark after which a window is final.

Fixture: the cumulative counter above, sent newest first, one point per
request, with the first two requests flushed to a segment before the rest
arrive.

- Increase over `(T, T+60]`: still **52**; over `(T+20, T+40]`: **20**.

### Overlapping writers

OTLP assumes a single writer per series. Two writers can produce the same
series when an identifying attribute is missing, for example two
instances that both export `service.name = api` and nothing else.

- **Cumulative, different start times:** each writer's points form their
  own run, so the reference increase counts each writer from its own
  start. This is right when the writers count different events.
- **Cumulative, same or unknown start time:** the points interleave in
  one run and look like resets. The answer is wrong, and only a shared
  non-null start time can be detected, by a value that decreases within
  its run.
- **Delta:** intervals of one series overlap. The reference increase adds
  both writers' points.

In every case the series identity is wrong, so the overlap query below
reports it. An answer for a reported series should not be trusted.

Fixture (cumulative): writer A starts at 0 and reports 10 at 10, 20 at
30 and 30 at 50. Writer B starts at 5 and reports 4 at 20 and 8 at 40.
Both send the same series.

- Increase over `(T, T+60]`: 30 + 8 = **38**.
- Without start times (a single sequence with reset detection), the same
  points would give 10 + 4 + 16 + 8 + 22 = 60.

Fixture (delta): `(0, 10]: 3` and `(10, 20]: 4` from one writer,
`(5, 15]: 2` from another, all on one series.

- Increase over `(T, T+60]`: **9**.

The overlap query reports, for the cumulative fixture, writer B's run
(it starts at 5, before writer A's last point at 50). For the delta
fixture, it reports `(5, 15]` and `(10, 20]`: each starts before the
previous point's time (10 and 15). It also reports conflicts: two values
for one series, start time and time. For the reset fixture it reports
nothing, because the new run starts at 35, after the old run's last
point at 30.

<!-- query: sum-overlaps -->
```sql
WITH points AS (
  SELECT DISTINCT series_id, temporality, start_timestamp, "timestamp",
         value_int AS vi, value_double AS vd
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'sum'
    AND temporality IN (1, 2)
    AND (value_int IS NOT NULL OR value_double IS NOT NULL)
), conflicts AS (
  SELECT series_id, start_timestamp, "timestamp", 'conflicting values' AS kind
  FROM points
  GROUP BY series_id, start_timestamp, "timestamp"
  HAVING COUNT(*) > 1
), delta AS (
  SELECT series_id, start_timestamp, "timestamp",
         LAG("timestamp") OVER (PARTITION BY series_id
                                ORDER BY "timestamp", start_timestamp) AS prev_end
  FROM points
  WHERE temporality = 1
), runs AS (
  SELECT series_id, start_timestamp,
         MIN("timestamp") AS first_ts, MAX("timestamp") AS last_ts
  FROM points
  WHERE temporality = 2 AND start_timestamp IS NOT NULL
  GROUP BY series_id, start_timestamp
), earlier AS (
  SELECT series_id, start_timestamp, first_ts,
         MAX(last_ts) OVER (PARTITION BY series_id ORDER BY start_timestamp
                            ROWS BETWEEN UNBOUNDED PRECEDING
                                     AND 1 PRECEDING) AS prev_end
  FROM runs
), decreases AS (
  SELECT series_id, start_timestamp, "timestamp", vi,
         COALESCE(CAST(vi AS DOUBLE), vd) AS v,
         LAG(vi) OVER w AS prev_i,
         LAG(COALESCE(CAST(vi AS DOUBLE), vd)) OVER w AS prev
  FROM points
  WHERE temporality = 2 AND start_timestamp IS NOT NULL
  WINDOW w AS (PARTITION BY series_id, start_timestamp
               ORDER BY "timestamp", vi, vd)
)
SELECT series_id, start_timestamp, "timestamp", kind FROM conflicts
UNION ALL
SELECT series_id, start_timestamp, "timestamp",
       'delta interval overlaps the previous point' FROM delta
WHERE start_timestamp < prev_end
UNION ALL
SELECT series_id, start_timestamp, first_ts,
       'cumulative run starts before an earlier run ended' FROM earlier
WHERE start_timestamp < prev_end
UNION ALL
SELECT series_id, start_timestamp, "timestamp",
       'cumulative value decreases within its run' FROM decreases
WHERE CASE WHEN vi IS NOT NULL AND prev_i IS NOT NULL THEN vi < prev_i
           ELSE v < prev END
ORDER BY series_id, start_timestamp, "timestamp", kind
```

## Latest value of a gauge and staleness

Question: what is a gauge's current value, summed across its series (for
example the total queue depth)?

A series contributes its latest point in the lookback window
`($from, $to]`, unless that point carries no value. Points with the
no-recorded-value flag mark a series as ended
([data model](data-model.md#no-recorded-value-points)). A series with no
point in the window is stale and contributes nothing. Use a lookback of
5 minutes (`$from = $to - 300 s`), the Prometheus default, unless the
exporter's interval is known. When a value and a marker share the latest
timestamp, the marker wins.

<!-- query: gauge-latest -->
```sql
WITH latest AS (
  SELECT series_id,
         COALESCE(CAST(value_int AS DOUBLE), value_double) AS v,
         ROW_NUMBER() OVER (
           PARTITION BY series_id
           ORDER BY "timestamp" DESC,
                    (value_int IS NULL AND value_double IS NULL) DESC
         ) AS rn
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'gauge'
    AND "timestamp" > to_timestamp_nanos($from)
    AND "timestamp" <= to_timestamp_nanos($to)
)
SELECT COALESCE(SUM(v), 0) AS total FROM latest WHERE rn = 1
```

Fixture: gauge `queue_depth`, five series (attribute `queue`), evaluated
at `T+600` with the lookback `(T+300, T+600]`.

| Series | Points (time: value) | Contributes |
|---|---|---|
| a | 100: 9, 540: 7 | 7 |
| b | 200: 100 | nothing (stale: no point in the window) |
| c | 480: 50, 570: marker | nothing (ended by the marker) |
| d | 590: 4, 600: 6 | 6 |
| e | 590: 3, 590: marker | nothing (the marker wins the tie) |

Expected: **13**. The last stored value of every series, ignoring the
window and the markers, would give 7 + 100 + 50 + 6 + 3 = 166.

## Histogram aggregation

Question: how many observations fell into each bucket across several
series in a window, for example to plot a latency distribution?

- Explicit-bucket histograms merge by adding bucket counts, `count` and
  `sum`, but only when their bucket bounds are identical. Different
  bounds cannot be merged without assuming how observations spread inside
  a bucket. The reference query returns one result per set of bounds and
  never merges across them.
- Delta points contribute their counts. Cumulative points contribute
  their increase, with the counter rules above: runs share a start time,
  the first point of a run counts in full when its start time is known,
  and a decrease of `count` within a run is a reset.
- A cumulative point whose bounds differ from the previous point of its
  run has no comparable baseline: its buckets cannot be subtracted from
  the old ones, and its full value would count earlier observations
  again. Its interval is unknown and contributes nothing (the answer is a
  lower bound); the next point with the same bounds is compared with it.
  See [Bounds change within a run](#bounds-change-within-a-run).
- The bucket counts the queries return are therefore observations from
  comparable intervals. A zero means no observations could be attributed
  to that bucket, not that none occurred: a window that contains only a
  bounds change returns zero for every bucket, while the actual number of
  observations may be positive.
- `min` and `max` describe a point's own interval. Cumulative points do
  not give them for an arbitrary window, so they are not aggregated here.

<!-- query: histogram-buckets -->
```sql
WITH points AS (
  SELECT DISTINCT series_id, temporality, start_timestamp, "timestamp",
         array_to_string(explicit_bounds, ',') AS bounds,
         bucket_counts, "count", "sum"
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'histogram'
    AND temporality IN (1, 2) AND "count" IS NOT NULL
    AND "timestamp" <= to_timestamp_nanos($to)
), steps AS (
  SELECT bounds, "timestamp", bucket_counts, "sum",
         LAG(bucket_counts) OVER w AS prev_buckets,
         LAG("sum") OVER w AS prev_sum,
         CASE
           WHEN temporality = 1 THEN 'own'
           WHEN LAG("count") OVER w IS NULL AND start_timestamp IS NULL
             THEN 'none'
           WHEN LAG("count") OVER w IS NULL THEN 'own'
           WHEN bounds IS DISTINCT FROM LAG(bounds) OVER w THEN 'none'
           WHEN "count" < LAG("count") OVER w THEN 'own'
           ELSE 'diff'
         END AS mode
  FROM points
  WINDOW w AS (PARTITION BY series_id, start_timestamp ORDER BY "timestamp")
), in_window AS (
  SELECT * FROM steps WHERE "timestamp" > to_timestamp_nanos($from)
), buckets AS (
  SELECT bounds, mode, bucket_counts, prev_buckets,
         unnest(range(1, CAST(array_length(bucket_counts) AS BIGINT) + 1))
           AS bucket
  FROM in_window
)
SELECT bounds, bucket, SUM(CASE mode
    WHEN 'own' THEN CAST(bucket_counts[bucket] AS DECIMAL(38, 0))
    WHEN 'diff' THEN CAST(bucket_counts[bucket] AS DECIMAL(38, 0))
                     - CAST(prev_buckets[bucket] AS DECIMAL(38, 0))
    ELSE 0
  END) AS observations
FROM buckets
GROUP BY bounds, bucket
ORDER BY bounds, bucket
```

**Result type.**
- `observations` is `DECIMAL(38, 0)`. Bucket counts are unsigned 64-bit
  (`UInt64`), so, as for integer counters, they are widened before
  subtraction and summing.
- A `BIGINT` cast would fail above i64::MAX (2^63 - 1), and a 64-bit sum
  could overflow.
- `bucket` stays `BIGINT`: that cast only builds array positions.
- Over the HTTP API the value is an exact JSON number. A client that
  parses JSON numbers as doubles rounds values above 2^53.

**Examples**, with bounds `[1]`, so two buckets:

| Points | Window | Result (`observations`) |
|---|---|---|
| A delta point with bucket counts 9223372036854775808 (2^63) and 0 | contains it | **9223372036854775808** and 0 |
| Cumulative readings 2^63 and 2^63 + 1 in the first bucket, same start time | only the second | **1** and 0 |
| Cumulative readings 2^63 and 2^63 + 1 in the first bucket, same start time | both | **9223372036854775809** and 0 |
| Two delta points of 18446744073709551615 (u64::MAX) each in the first bucket | both | **36893488147419103230** and 0 |

The total of the last example exceeds 64 bits.

The total `sum` of observations uses the same point rules:

<!-- query: histogram-sum -->
```sql
WITH points AS (
  SELECT DISTINCT series_id, temporality, start_timestamp, "timestamp",
         array_to_string(explicit_bounds, ',') AS bounds, "count", "sum"
  FROM metrics
  WHERE metric_name = '$metric' AND metric_type = 'histogram'
    AND temporality IN (1, 2) AND "count" IS NOT NULL
    AND "timestamp" <= to_timestamp_nanos($to)
), steps AS (
  SELECT bounds, "timestamp", temporality, start_timestamp, "count", "sum",
         LAG("count") OVER w AS prev_count, LAG("sum") OVER w AS prev_sum,
         LAG(bounds) OVER w AS prev_bounds
  FROM points
  WINDOW w AS (PARTITION BY series_id, start_timestamp ORDER BY "timestamp")
)
SELECT bounds,
  SUM(CASE
    WHEN temporality = 1 THEN "sum"
    WHEN prev_count IS NULL AND start_timestamp IS NULL THEN 0
    WHEN prev_count IS NULL THEN "sum"
    WHEN bounds IS DISTINCT FROM prev_bounds THEN 0
    WHEN "count" < prev_count THEN "sum"
    ELSE "sum" - prev_sum
  END) AS total
FROM steps
WHERE "timestamp" > to_timestamp_nanos($from)
GROUP BY bounds
ORDER BY bounds
```

Fixture: histogram `latency_ms`. Series `/a`, `/b`, `/c` and `/e` use
the bounds `10,100` (three buckets); series `/d` uses `5,50`.

| Series | Temporality | Start | Time | Buckets | Count | Sum |
|---|---|---|---|---|---|---|
| /a | delta | 0 | 10 | 1, 2, 0 | 3 | 60 |
| /a | delta | 10 | 20 | 0, 1, 1 | 2 | 170 |
| /b | delta | 0 | 10 | 2, 0, 0 | 2 | 8 |
| /c | cumulative | 0 | 10 | 1, 0, 0 | 1 | 5 |
| /c | cumulative | 0 | 20 | 1, 1, 0 | 2 | 55 |
| /c | cumulative | 25 | 30 | 0, 1, 0 | 1 | 40 |
| /e | cumulative | none | 10 | 2, 0, 0 | 2 | 10 |
| /e | cumulative | none | 20 | 1, 0, 0 | 1 | 3 |
| /d | delta | 0 | 10 | 0, 3, 1 | 4 | 300 |

Expected over `(T, T+60]`:

| Bounds | Buckets | Sum |
|---|---|---|
| `10,100` | 5, 5, 1 | 336 |
| `5,50` | 0, 3, 1 | 300 |

Series `/c` contributes 1, 2, 0 and a sum of 95: 5 at 10; 1 observation
in the second bucket and 50 at 20; and, after the restart at 25, 1 and
40 at 30. Adding the stored cumulative buckets instead would give
2, 2, 0 for `/c`. Series `/e` has no start time: its first point gives no
baseline and contributes nothing, and its `count` drops at 20 (a reset),
so that point counts in full: 1, 0, 0 and a sum of 3.

### Bounds change within a run

Fixture: histogram `latency_ms`, series `/f`, cumulative, start time 0
throughout, but the bounds change from `10,100` to `20,200` at 20.

| Time | Bounds | Buckets | Count | Sum | Contributes |
|---|---|---|---|---|---|
| 10 | `10,100` | 1, 0, 0 | 1 | 5 | 1, 0, 0 and 5 (first point, start known) |
| 20 | `20,200` | 2, 1, 0 | 3 | 60 | nothing: `(T+10, T+20]` is unknown |
| 30 | `20,200` | 3, 2, 1 | 6 | 400 | 1, 1, 1 and 340 (compared with 20) |

Expected over `(T, T+60]`:

| Bounds | Buckets | Sum |
|---|---|---|
| `10,100` | 1, 0, 0 | 5 |
| `20,200` | 1, 1, 1 | 340 |

Over `(T+10, T+20]`, which contains only the bounds change, the queries
return 0, 0, 0 and a sum of 0 for `20,200`: the 2 observations in that
interval cannot be attributed to buckets.

Subtracting the point at 10 from the point at 20 would mix bucket
layouts and give 2, 2, 1 and a sum of 395 for `20,200`. Counting the
point at 20 in full would count the observation at 10 again.

## Not covered yet

- **Exponential histograms:** points of the same scale merge by adding
  bucket counts at equal indices (offset + position). Different scales
  merge after downscaling the finer one (merging 2^k adjacent buckets).
  This is defined here but has no reference query yet.
- **Summaries:** quantiles of different series or intervals cannot be
  combined. Only `count` and `sum` aggregate, with the counter rules.
- **Non-monotonic sums** (up-down counters): a cumulative one is read like
  a gauge (latest value); a delta one adds up its changes.
- **Rates, quantile estimates and resampling** are PLAN step 23.
