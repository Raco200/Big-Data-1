WITH base AS (
  SELECT
    op_unique_carrier AS carrier,
    origin AS airport,
    month AS month,
    arr_delay,
    cancelled
  FROM flights_quarter
),
agg AS (
  SELECT
    carrier,
    airport,
    COUNT(*) AS num_flights,
    MIN(arr_delay) AS min_arr_delay,
    MAX(arr_delay) AS max_arr_delay,
    AVG(arr_delay) AS avg_arr_delay,
    AVG(CASE WHEN cancelled = 1 THEN 1.0 ELSE 0.0 END) AS cancellation_rate
  FROM base
  GROUP BY carrier, airport
),
months AS (
  SELECT
    carrier,
    airport,
    concat_ws(',', sort_array(collect_set(CAST(month AS STRING)))) AS months_operating
  FROM base
  GROUP BY carrier, airport
)
SELECT
  a.carrier,
  a.airport,
  a.num_flights,
  a.min_arr_delay,
  a.max_arr_delay,
  a.avg_arr_delay,
  a.cancellation_rate,
  m.months_operating
FROM agg a
JOIN months m
  ON a.carrier = m.carrier AND a.airport = m.airport
ORDER BY a.carrier, a.airport;