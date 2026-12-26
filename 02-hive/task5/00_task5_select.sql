SET hive.cli.print.header=false;
USE ${hiveconf:demo_db};

-- Keep milliseconds; equal-time events have no reliable order in this schema.
-- For ties, process opening and closing before receipts, with closing taking precedence.
WITH events AS (
    SELECT userinn, kktregid, subtype,
           CAST(regexp_extract(datetime, '(\\d{13})', 1) AS BIGINT) AS ts
    FROM kkt_transactions_parquet
    WHERE subtype IN ('receipt', 'openShift', 'closeShift')
      AND userinn IS NOT NULL AND kktregid IS NOT NULL
), valid_events AS (
    SELECT * FROM events WHERE ts IS NOT NULL
), states AS (
    SELECT userinn, kktregid, subtype,
           MAX(CASE WHEN subtype = 'openShift' THEN ts END)
               OVER (PARTITION BY userinn, kktregid ORDER BY ts
                     RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_open,
           MAX(CASE WHEN subtype = 'closeShift' THEN ts END)
               OVER (PARTITION BY userinn, kktregid ORDER BY ts
                     RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_close
    FROM valid_events
)
SELECT DISTINCT userinn
FROM states
WHERE subtype = 'receipt'
  AND (last_open IS NULL OR last_close >= last_open)
ORDER BY userinn ASC
LIMIT 50;
