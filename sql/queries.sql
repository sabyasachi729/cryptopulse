-- CryptoPulse example analytics queries (PostgreSQL).
-- Run these against the cryptopulse database. All queries are read-only.
-- They are in a sequence: run them top to bottom.
--   Section 1 (1-6):   first, what data do we have? Inventory and completeness.
--   Section 2 (7-24):  prices and the market.
--   Section 3 (25-32): data quality: what was checked, what failed.
--   Section 4 (33-40): the pipeline itself: runs, errors, speed.

-- ============================================================================
-- Section 1: First, what data do we have?
-- ============================================================================

-- 1. Full coin catalog with stats --------------------------------------------
-- Every coin the pipeline knows, with how much data each one has.
SELECT
    c.id, c.symbol, c.name,
    c.first_seen_at, c.last_seen_at,
    COUNT(p.id) AS observations,
    MAX(p.observed_at) AS last_price_at,
    MIN(p.price) AS lowest_price,
    MAX(p.price) AS highest_price
FROM cryptocurrencies c
LEFT JOIN crypto_prices p ON p.coin_id = c.id
GROUP BY c.id, c.symbol, c.name, c.first_seen_at, c.last_seen_at
ORDER BY c.id;

-- 2. Freshness: days since the last observation per coin ----------------------
SELECT
    coin_id,
    MAX(observed_at) AS last_observed,
    ROUND((EXTRACT(EPOCH FROM (NOW() - MAX(observed_at))) / 86400)::numeric, 2)
        AS days_since_last
FROM crypto_prices
GROUP BY coin_id
ORDER BY last_observed;

-- 3. Data completeness: observations per coin per day --------------------------
-- Thin days (fewer observations than usual) mean runs were missed or
-- records were rejected.
SELECT
    coin_id,
    DATE_TRUNC('day', observed_at) AS day,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id, DATE_TRUNC('day', observed_at)
ORDER BY day, coin_id;

-- 4. Missing values per coin -----------------------------------------------------
SELECT
    coin_id,
    COUNT(*) AS observations,
    COUNT(*) FILTER (WHERE price IS NULL) AS missing_price,
    COUNT(*) FILTER (WHERE market_cap IS NULL) AS missing_market_cap,
    COUNT(*) FILTER (WHERE total_volume IS NULL) AS missing_volume
FROM crypto_prices
GROUP BY coin_id
ORDER BY coin_id;

-- 5. Duplicate check ---------------------------------------------------------------
-- Same coin observed twice at the same time: should return no rows,
-- because the pipeline skips duplicates on load.
SELECT
    coin_id, observed_at,
    COUNT(*) AS rows
FROM crypto_prices
GROUP BY coin_id, observed_at
HAVING COUNT(*) > 1
ORDER BY rows DESC;

-- 6. Raw ingestion audit --------------------------------------------------------------
-- How many records each run preserved, and where the raw file lives.
SELECT
    run_id, source, record_count, ingested_at, raw_file_path
FROM raw_ingestion
ORDER BY ingested_at DESC
LIMIT 10;

-- ============================================================================
-- Section 2: Prices and the market
-- ============================================================================

-- 7. Latest price for every coin -------------------------------------------------------
-- The most recent observed price per coin (latest observed_at wins).
SELECT DISTINCT ON (coin_id)
    coin_id, symbol, name, price, market_cap, total_volume,
    price_change_percentage_24h, currency, observed_at, source
FROM crypto_prices
ORDER BY coin_id, observed_at DESC;

-- 8. Latest prices for one coin ------------------------------------------------------------
-- SELECT * FROM crypto_prices
-- WHERE coin_id = 'bitcoin'
-- ORDER BY observed_at DESC
-- LIMIT 10;

-- 9. Price history for one coin ---------------------------------------------------------------
-- Every stored price for Bitcoin, oldest first (change the coin_id for
-- another coin, and add a date filter to zoom into one period).
SELECT observed_at, price, market_cap, total_volume
FROM crypto_prices
WHERE coin_id = 'bitcoin'
ORDER BY observed_at;

-- 10. All-time high and low price per coin --------------------------------------------------------
SELECT
    coin_id,
    MAX(price) AS all_time_high,
    MIN(price) AS all_time_low,
    MIN(observed_at) AS first_observed,
    MAX(observed_at) AS last_observed,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id
ORDER BY coin_id;

-- 11. Overall return since first observation ---------------------------------------------------------
-- First stored price vs latest stored price per coin.
WITH firsts AS (
    SELECT DISTINCT ON (coin_id)
        coin_id, price AS first_price, observed_at AS first_at
    FROM crypto_prices
    ORDER BY coin_id, observed_at ASC
),
lasts AS (
    SELECT DISTINCT ON (coin_id)
        coin_id, price AS last_price, observed_at AS last_at
    FROM crypto_prices
    ORDER BY coin_id, observed_at DESC
)
SELECT
    f.coin_id, f.first_price, l.last_price,
    ROUND(100.0 * (l.last_price - f.first_price)
        / NULLIF(f.first_price, 0), 2) AS return_pct,
    f.first_at, l.last_at
FROM firsts f
JOIN lasts l USING (coin_id)
ORDER BY return_pct DESC;

-- 12. Top gainers and losers (latest snapshot, ranked) -----------------------------------------------
-- Ranked by 24h percentage change, best first.
SELECT
    coin_id, symbol, price, price_change_percentage_24h, observed_at
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY coin_id ORDER BY observed_at DESC) AS rn
    FROM crypto_prices
) latest
WHERE rn = 1
ORDER BY price_change_percentage_24h DESC;

-- 13. Biggest 24h movers in the latest snapshot ---------------------------------------------------------
-- Largest absolute 24h percentage change among the latest observation
-- of each coin.
SELECT DISTINCT ON (coin_id)
    coin_id, symbol, price, price_change_percentage_24h, observed_at
FROM crypto_prices
ORDER BY coin_id, observed_at DESC;

-- (Same, ranked:)
-- SELECT coin_id, symbol, price, price_change_percentage_24h, observed_at
-- FROM (
--     SELECT *, ROW_NUMBER() OVER (
--         PARTITION BY coin_id ORDER BY observed_at DESC) AS rn
--     FROM crypto_prices
-- ) latest WHERE rn = 1
-- ORDER BY ABS(price_change_percentage_24h) DESC;

-- 14. Biggest single-day moves --------------------------------------------------------------------------------
-- Largest day-over-day change in the daily average price, either direction.
WITH daily AS (
    SELECT
        coin_id,
        DATE_TRUNC('day', observed_at) AS day,
        AVG(price) AS avg_price
    FROM crypto_prices
    GROUP BY coin_id, DATE_TRUNC('day', observed_at)
),
changes AS (
    SELECT
        coin_id, day, avg_price,
        LAG(avg_price) OVER (PARTITION BY coin_id ORDER BY day) AS prev_price
    FROM daily
)
SELECT
    coin_id, day, avg_price, prev_price,
    ROUND(100.0 * (avg_price - prev_price)
        / NULLIF(prev_price, 0), 2) AS day_change_pct
FROM changes
WHERE prev_price IS NOT NULL
ORDER BY ABS(day_change_pct) DESC
LIMIT 10;

-- 15. Daily average / min / max price per coin -----------------------------------------------------------------------
SELECT
    coin_id,
    DATE_TRUNC('day', observed_at) AS day,
    AVG(price) AS avg_price,
    MIN(price) AS min_price,
    MAX(price) AS max_price,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id, DATE_TRUNC('day', observed_at)
ORDER BY coin_id, day;

-- 16. Daily volatility per coin -------------------------------------------------------------------------------------------
-- Standard deviation of the price within each day: higher means the
-- coin swung more that day.
SELECT
    coin_id,
    DATE_TRUNC('day', observed_at) AS day,
    ROUND(STDDEV(price)::numeric, 4) AS price_stddev,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id, DATE_TRUNC('day', observed_at)
ORDER BY coin_id, day;

-- 17. Hourly average price per coin ---------------------------------------------------------------------------------------------
-- Intraday trend: the average price in each hour.
SELECT
    coin_id,
    DATE_TRUNC('hour', observed_at) AS hour,
    ROUND(AVG(price)::numeric, 4) AS avg_price,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id, DATE_TRUNC('hour', observed_at)
ORDER BY coin_id, hour;

-- 18. Average 24h change per coin ----------------------------------------------------------------------------------------------------
-- Is a coin usually up or down on a typical day?
SELECT
    coin_id,
    ROUND(AVG(price_change_percentage_24h)::numeric, 2) AS avg_24h_change_pct,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id
ORDER BY avg_24h_change_pct DESC;

-- 19. Daily volume trend per coin ------------------------------------------------------------------------------------------------------------
SELECT
    coin_id,
    DATE_TRUNC('day', observed_at) AS day,
    SUM(total_volume) AS total_volume,
    AVG(total_volume) AS avg_volume
FROM crypto_prices
WHERE total_volume IS NOT NULL
GROUP BY coin_id, DATE_TRUNC('day', observed_at)
ORDER BY coin_id, day;

-- 20. Volume on up days vs down days -------------------------------------------------------------------------------------------------------------------
SELECT
    coin_id,
    ROUND(AVG(total_volume) FILTER (
        WHERE price_change_percentage_24h > 0)::numeric, 2) AS avg_volume_up_days,
    ROUND(AVG(total_volume) FILTER (
        WHERE price_change_percentage_24h < 0)::numeric, 2) AS avg_volume_down_days,
    COUNT(*) FILTER (WHERE price_change_percentage_24h > 0) AS up_days,
    COUNT(*) FILTER (WHERE price_change_percentage_24h < 0) AS down_days
FROM crypto_prices
GROUP BY coin_id
ORDER BY coin_id;

-- 21. Total trading volume, all time ----------------------------------------------------------------------------------------------------------------------------
SELECT
    coin_id,
    SUM(total_volume) AS total_volume_all_time,
    COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id
ORDER BY total_volume_all_time DESC;

-- 22. Price vs volume correlation per coin -------------------------------------------------------------------------------------------------------------------------------
-- +1 means volume rises with price, -1 means the opposite, 0 means no link.
SELECT
    coin_id,
    ROUND(corr(price, total_volume)::numeric, 3) AS price_volume_corr,
    COUNT(*) AS observations
FROM crypto_prices
WHERE total_volume IS NOT NULL
GROUP BY coin_id
ORDER BY coin_id;

-- 23. Market-cap ranking (latest snapshot, with share of total) ----------------------------------------------------------------------------------------------------------------------
SELECT
    coin_id, symbol, market_cap,
    ROUND(100.0 * market_cap / SUM(market_cap) OVER (), 2)
        AS share_of_total_pct,
    observed_at
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY coin_id ORDER BY observed_at DESC) AS rn
    FROM crypto_prices
) latest
WHERE rn = 1
ORDER BY market_cap DESC;

-- 24. Market-cap dominance over time --------------------------------------------------------------------------------------------------------------------------------------
-- Each coin's share of the total market cap, day by day.
WITH daily AS (
    SELECT
        coin_id,
        DATE_TRUNC('day', observed_at) AS day,
        SUM(market_cap) AS day_cap
    FROM crypto_prices
    GROUP BY coin_id, DATE_TRUNC('day', observed_at)
)
SELECT
    coin_id, day, day_cap,
    ROUND(100.0 * day_cap / SUM(day_cap) OVER (PARTITION BY day), 2)
        AS share_pct
FROM daily
ORDER BY day, share_pct DESC;

-- ============================================================================
-- Section 3: Data quality: what was checked, what failed
-- ============================================================================

-- 25. Data-quality stats per rule ----------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    rule_id,
    COUNT(*) AS runs_checked,
    SUM(checked_count) AS total_checked,
    SUM(failed_count) AS total_failed,
    SUM(warned_count) AS total_warned,
    ROUND(100.0 * SUM(failed_count) / NULLIF(SUM(checked_count), 0), 2)
        AS failed_pct
FROM data_quality_results
WHERE rule_id <> 'overall'
GROUP BY rule_id
ORDER BY total_failed DESC;

-- 26. Quality summary per run ---------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id,
    SUM(checked_count) AS checked,
    SUM(failed_count) AS failed,
    SUM(warned_count) AS warned
FROM data_quality_results
GROUP BY run_id
ORDER BY run_id DESC;

-- 27. Rules that never fail -----------------------------------------------------------------------------------------------------------------------------------------------------------
-- Quality rules with zero failures and zero warnings across all runs.
SELECT
    rule_id,
    SUM(checked_count) AS checked,
    SUM(failed_count) AS failed,
    SUM(warned_count) AS warned
FROM data_quality_results
WHERE rule_id <> 'overall'
GROUP BY rule_id
HAVING SUM(failed_count) = 0 AND SUM(warned_count) = 0
ORDER BY rule_id;

-- 28. Rejection reasons ------------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    rule_id,
    COUNT(*) AS rejected_records,
    MIN(reason) AS example_reason
FROM rejected_records
GROUP BY rule_id
ORDER BY rejected_records DESC;

-- 29. Rejections per coin ----------------------------------------------------------------------------------------------------------------------------------------------------------------------
-- Which coins get rejected most, and by which rule.
SELECT
    coin_id, rule_id,
    COUNT(*) AS rejected_records,
    MIN(reason) AS example_reason
FROM rejected_records
GROUP BY coin_id, rule_id
ORDER BY rejected_records DESC;

-- 30. Rejections in the latest run, in full --------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id, coin_id, rule_id, reason, detected_at
FROM rejected_records
WHERE run_id = (
    SELECT run_id FROM pipeline_runs ORDER BY started_at DESC LIMIT 1
)
ORDER BY detected_at;

-- 31. Rejection rate by source ---------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    source,
    COUNT(*) AS runs,
    SUM(records_extracted) AS extracted,
    SUM(records_rejected) AS rejected,
    ROUND(100.0 * SUM(records_rejected)
        / NULLIF(SUM(records_extracted), 0), 2) AS rejected_pct
FROM pipeline_runs
GROUP BY source
ORDER BY rejected_pct DESC;

-- 32. Acceptance rate per run, over time ----------------------------------------------------------------------------------------------------------------------------------------------------------
-- The share of extracted records that were accepted, run by run.
SELECT
    run_id, started_at, source,
    records_extracted,
    records_accepted,
    ROUND(100.0 * records_accepted
        / NULLIF(records_extracted, 0), 2) AS accepted_pct,
    records_rejected,
    duplicates
FROM pipeline_runs
ORDER BY started_at;

-- ============================================================================
-- Section 4: The pipeline itself: runs, errors, speed
-- ============================================================================

-- 33. Recent runs with their counts ---------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id, started_at, finished_at, status, source,
    records_extracted, records_transformed, records_accepted,
    records_rejected, duplicates, records_inserted, duration_seconds
FROM pipeline_runs
ORDER BY started_at DESC
LIMIT 10;

-- 34. Pipeline run success rates ------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    status,
    COUNT(*) AS runs,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_runs,
    AVG(duration_seconds) AS avg_duration_seconds
FROM pipeline_runs
GROUP BY status
ORDER BY runs DESC;

-- 35. Runs per day, by source ----------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    DATE_TRUNC('day', started_at) AS day,
    source,
    COUNT(*) AS runs
FROM pipeline_runs
GROUP BY DATE_TRUNC('day', started_at), source
ORDER BY day, source;

-- 36. Slowest runs -----------------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id, started_at, source, status,
    duration_seconds, records_extracted
FROM pipeline_runs
WHERE duration_seconds IS NOT NULL
ORDER BY duration_seconds DESC
LIMIT 10;

-- 37. Failed runs ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id, started_at, source, error_message, duration_seconds
FROM pipeline_runs
WHERE status = 'FAILED'
ORDER BY started_at DESC;

-- 38. Pipeline errors --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    run_id, stage, error_type, message, occurred_at
FROM pipeline_errors
ORDER BY occurred_at DESC
LIMIT 20;

-- 39. Errors by stage and type ------------------------------------------------------------------------------------------------------------------------------------------------------------------------
SELECT
    stage, error_type,
    COUNT(*) AS error_count,
    MAX(occurred_at) AS last_seen
FROM pipeline_errors
GROUP BY stage, error_type
ORDER BY error_count DESC;

-- 40. Ingestion lag --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
-- Seconds between when a price was observed and when it was collected.
SELECT
    run_id, source,
    ROUND(AVG(EXTRACT(EPOCH FROM (collected_at - observed_at)))::numeric, 2)
        AS avg_lag_seconds,
    ROUND(MAX(EXTRACT(EPOCH FROM (collected_at - observed_at)))::numeric, 2)
        AS max_lag_seconds
FROM crypto_prices
GROUP BY run_id, source
ORDER BY avg_lag_seconds DESC;
