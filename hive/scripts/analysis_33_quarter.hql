WITH base AS (
  SELECT
    op_unique_carrier AS carrier,
    origin AS airport,
    dep_delay,
    arr_delay,
    cancelled
  FROM flights_quarter
),
carrier_airport AS (
  SELECT
    airport,
    carrier,
    COUNT(*) AS num_flights,
    AVG(dep_delay) AS avg_dep_delay,
    AVG(arr_delay) AS avg_arr_delay,
    AVG(CASE WHEN cancelled = 1 THEN 1.0 ELSE 0.0 END) AS cancellation_rate
  FROM base
  GROUP BY airport, carrier
),
airport_avg AS (
  SELECT
    airport,
    AVG(dep_delay) AS airport_avg_dep_delay
  FROM base
  GROUP BY airport
),
ranked AS (
  SELECT
    ca.airport,
    ca.carrier,
    ca.num_flights,
    ca.avg_dep_delay,
    ca.avg_arr_delay,
    ca.cancellation_rate,
    (ca.avg_dep_delay - aa.airport_avg_dep_delay) AS dep_delay_diff_vs_airport,
    RANK() OVER (PARTITION BY ca.airport ORDER BY ca.avg_dep_delay ASC) AS dep_delay_rank
  FROM carrier_airport ca
  JOIN airport_avg aa
    ON ca.airport = aa.airport
)
SELECT
  airport,
  carrier,
  num_flights,
  avg_dep_delay,
  avg_arr_delay,
  cancellation_rate,
  dep_delay_diff_vs_airport,
  dep_delay_rank
FROM ranked
ORDER BY airport, dep_delay_rank, carrier;