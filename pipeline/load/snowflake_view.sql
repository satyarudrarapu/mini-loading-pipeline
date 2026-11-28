-- Run these statements in Snowflake:
--   Snowflake Console → Worksheets → paste and run
--
-- Requirements from the project document (F9):
--   - View usgs.earthquakes_latest keeps one row per event id
--   - The row with the latest `updated` timestamp
--   - Converts epoch milliseconds to TIMESTAMP_NTZ in UTC
--   - count(*) = count(distinct id) in the view (test)
--
-- Use an X-Small warehouse with auto-suspend 60 seconds.

-- Step 1: Create database and schema

CREATE DATABASE IF NOT EXISTS usgs;

CREATE SCHEMA IF NOT EXISTS usgs.usgs;

-- Step 2: Create the base earthquakes table
-- This table stores ALL rows loaded by the Spark job.
-- The same event id may appear multiple times (once per data_date)
-- because the 24-hour live feed overlaps between pulls.
-- Deduplication happens in the view below (F9, N4).
-- Vendor fields and units are kept exactly as delivered (N4).

CREATE TABLE IF NOT EXISTS usgs.usgs.earthquakes (

    -- Unique event identifier from USGS
    id          VARCHAR,

    -- Earthquake properties — vendor fields, vendor units (N4)
    mag         FLOAT,       -- magnitude
    place       VARCHAR,     -- location description
    time        BIGINT,      -- epoch milliseconds UTC (raw vendor value)
    updated     BIGINT,      -- epoch milliseconds UTC (raw vendor value)
    tz          INTEGER,     -- timezone offset minutes
    url         VARCHAR,     -- USGS detail page URL
    detail      VARCHAR,     -- USGS detail API URL
    felt        INTEGER,     -- number of felt reports
    cdi         FLOAT,       -- community decimal intensity
    mmi         FLOAT,       -- maximum modified mercalli intensity
    alert       VARCHAR,     -- PAGER alert level (green/yellow/orange/red)
    status      VARCHAR,     -- automatic or reviewed
    tsunami     INTEGER,     -- 1 if tsunami warning issued
    sig         INTEGER,     -- significance score 0-1000
    net         VARCHAR,     -- contributing network code
    code        VARCHAR,     -- event code within network
    ids         VARCHAR,     -- comma-separated associated event IDs
    sources     VARCHAR,     -- comma-separated contributing networks
    types       VARCHAR,     -- comma-separated product types
    nst         INTEGER,     -- number of seismic stations used
    dmin        FLOAT,       -- minimum distance to station (degrees)
    rms         FLOAT,       -- RMS travel time residual (seconds)
    gap         FLOAT,       -- largest azimuthal gap (degrees)
    magType     VARCHAR,     -- magnitude type (ml, mw, mb, etc.)
    type        VARCHAR,     -- event type (earthquake, quarry blast, etc.)
    title       VARCHAR,     -- display title

    -- Geometry
    geometry_type   VARCHAR,
    longitude       FLOAT,
    latitude        FLOAT,
    depth_km        FLOAT,

    -- Partition column — the UTC calendar date this row belongs to
    data_date   DATE,

    -- Metadata column added by Spark job (F8)
    __metadata__    VARIANT  -- {"source_path":..., "load_time":..., "data_date":...}

);

-- Step 3: Create the earthquakes_latest view (F9)
-- Keeps ONE row per event id: the row with the latest updated value.
-- Converts epoch milliseconds to TIMESTAMP_NTZ in UTC.
-- This handles both vendor traps from the project document:
--   1. 24-hour overlap: same event appears in multiple data_date partitions
--   2. USGS revisions: same event id with different updated values
-- The view picks the most recently updated row for each id.
-- count(*) = count(distinct id) in this view (F9 test).

CREATE OR REPLACE VIEW usgs.usgs.earthquakes_latest AS

WITH ranked AS (
    SELECT
        *,
        -- Convert epoch ms → TIMESTAMP_NTZ UTC (F9)
        DATEADD(
            millisecond,
            time,
            '1970-01-01 00:00:00'::TIMESTAMP_NTZ
        ) AS time_utc,

        DATEADD(
            millisecond,
            updated,
            '1970-01-01 00:00:00'::TIMESTAMP_NTZ
        ) AS updated_utc,

        -- Rank by updated descending — latest revision = rank 1
        ROW_NUMBER() OVER (
            PARTITION BY id
            ORDER BY updated DESC
        ) AS _rn

    FROM usgs.usgs.earthquakes
    WHERE id IS NOT NULL
)

SELECT
    id,
    mag,
    place,
    time,
    time_utc,       -- epoch ms converted to TIMESTAMP_NTZ UTC (F9)
    updated,
    updated_utc,    -- epoch ms converted to TIMESTAMP_NTZ UTC (F9)
    tz,
    url,
    detail,
    felt,
    cdi,
    mmi,
    alert,
    status,
    tsunami,
    sig,
    net,
    code,
    ids,
    sources,
    types,
    nst,
    dmin,
    rms,
    gap,
    magType,
    type,
    title,
    geometry_type,
    longitude,
    latitude,
    depth_km,
    data_date,
    __metadata__

FROM ranked
WHERE _rn = 1;  -- keep only the latest revision per event id


-- -------------------------------------------------------
-- Step 4: Verify the view (F9 test)
-- -------------------------------------------------------
-- Run this after loading data. Expected: both counts are equal.

-- SELECT
--     COUNT(*)           AS total_rows,
--     COUNT(DISTINCT id) AS distinct_ids
-- FROM usgs.usgs.earthquakes_latest;

-- -------------------------------------------------------
-- Step 5: Set up the warehouse (project rules)
-- -------------------------------------------------------
-- Use X-Small warehouse, auto-suspend 60 seconds (project rule).

-- CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
--     WAREHOUSE_SIZE = 'X-SMALL'
--     AUTO_SUSPEND = 60
--     AUTO_RESUME = TRUE;
