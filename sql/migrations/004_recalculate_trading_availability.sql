-- Run after installing the trading-day function in 001_xetra_loader.sql.
-- Stored generated columns are not automatically recalculated when a function
-- they reference changes. Rewriting the source field recalculates only rows
-- whose current value differs, while preserving all source data.
BEGIN;

WITH dates AS MATERIALIZED (
    SELECT DISTINCT (published_at_utc AT TIME ZONE 'UTC')::date AS source_date
    FROM xetra_loader.listings
), changed AS (
    SELECT source_date FROM dates
    WHERE xetra_loader.next_business_day_utc(source_date) <>
        (source_date + CASE EXTRACT(ISODOW FROM source_date)::integer
            WHEN 5 THEN 3 WHEN 6 THEN 2 ELSE 1 END)::timestamp AT TIME ZONE 'UTC'
)
UPDATE xetra_loader.listings AS target
SET published_at_utc = target.published_at_utc
FROM changed
WHERE (target.published_at_utc AT TIME ZONE 'UTC')::date = changed.source_date
  AND target.available_at_utc IS DISTINCT FROM xetra_loader.next_business_day_utc(changed.source_date);

WITH dates AS MATERIALIZED (SELECT DISTINCT trade_date AS source_date FROM xetra_loader.eod_quotes),
changed AS (
    SELECT source_date FROM dates
    WHERE xetra_loader.next_business_day_utc(source_date) <>
        (source_date + CASE EXTRACT(ISODOW FROM source_date)::integer
            WHEN 5 THEN 3 WHEN 6 THEN 2 ELSE 1 END)::timestamp AT TIME ZONE 'UTC'
)
UPDATE xetra_loader.eod_quotes AS target
SET trade_date = target.trade_date
FROM changed
WHERE target.trade_date = changed.source_date
  AND target.available_at_utc IS DISTINCT FROM xetra_loader.next_business_day_utc(changed.source_date);

WITH dates AS MATERIALIZED (SELECT DISTINCT event_date AS source_date FROM xetra_loader.dividends),
changed AS (
    SELECT source_date FROM dates
    WHERE xetra_loader.next_business_day_utc(source_date) <>
        (source_date + CASE EXTRACT(ISODOW FROM source_date)::integer
            WHEN 5 THEN 3 WHEN 6 THEN 2 ELSE 1 END)::timestamp AT TIME ZONE 'UTC'
)
UPDATE xetra_loader.dividends AS target
SET event_date = target.event_date
FROM changed
WHERE target.event_date = changed.source_date
  AND target.available_at_utc IS DISTINCT FROM xetra_loader.next_business_day_utc(changed.source_date);

WITH dates AS MATERIALIZED (SELECT DISTINCT event_date AS source_date FROM xetra_loader.splits),
changed AS (
    SELECT source_date FROM dates
    WHERE xetra_loader.next_business_day_utc(source_date) <>
        (source_date + CASE EXTRACT(ISODOW FROM source_date)::integer
            WHEN 5 THEN 3 WHEN 6 THEN 2 ELSE 1 END)::timestamp AT TIME ZONE 'UTC'
)
UPDATE xetra_loader.splits AS target
SET event_date = target.event_date
FROM changed
WHERE target.event_date = changed.source_date
  AND target.available_at_utc IS DISTINCT FROM xetra_loader.next_business_day_utc(changed.source_date);

COMMIT;
