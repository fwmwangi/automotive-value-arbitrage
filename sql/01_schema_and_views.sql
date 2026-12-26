-- ============================================================================
-- AUTOMOTIVE PRICING INTELLIGENCE & FRONTLINE DEAL DESK (2026)
-- Stage 3: 5-Table Star Schema DDL, Indexes & Production Executive SQL Views
-- ============================================================================

PRAGMA foreign_keys = ON;

-- ----------------------------------------------------------------------------
-- 1. DROP EXISTING VIEWS & TABLES (IDEMPOTENT REBUILD)
-- ----------------------------------------------------------------------------
DROP VIEW IF EXISTS vw_rep_margin_leakage;
DROP VIEW IF EXISTS vw_inspection_grade_uplift;
DROP VIEW IF EXISTS vw_rolling_30d_quota_attainment;
DROP VIEW IF EXISTS vw_depreciation_kebs_sweet_spot;
DROP VIEW IF EXISTS vw_kenya_market_benchmarks;

DROP TABLE IF EXISTS fact_vehicle_sales;
DROP TABLE IF EXISTS dim_vehicle;
DROP TABLE IF EXISTS dim_sales_rep;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_kenya_price_index;

-- ----------------------------------------------------------------------------
-- 2. DIMENSION TABLES (4)
-- ----------------------------------------------------------------------------
CREATE TABLE dim_vehicle (
    vin             TEXT PRIMARY KEY,
    model_year      INTEGER NOT NULL,
    make            TEXT NOT NULL,
    model           TEXT NOT NULL,
    trim            TEXT NOT NULL,
    body_type       TEXT NOT NULL,
    transmission    TEXT NOT NULL,
    color           TEXT NOT NULL,
    interior        TEXT NOT NULL
);

CREATE TABLE dim_sales_rep (
    rep_id                  TEXT PRIMARY KEY,
    rep_name                TEXT NOT NULL,
    regional_hub            TEXT NOT NULL,
    simulated_profile_tier  TEXT NOT NULL,
    monthly_unit_quota      INTEGER NOT NULL CHECK (monthly_unit_quota > 0),
    monthly_gmv_quota_usd   REAL NOT NULL CHECK (monthly_gmv_quota_usd > 0),
    base_commission_rate    REAL NOT NULL CHECK (base_commission_rate > 0 AND base_commission_rate < 0.25),
    tenure_months           INTEGER NOT NULL,
    data_layer              TEXT NOT NULL
);

CREATE TABLE dim_date (
    full_date       TEXT NOT NULL UNIQUE,
    date_key        INTEGER PRIMARY KEY,
    year            INTEGER NOT NULL,
    quarter         TEXT NOT NULL,
    month_num       INTEGER NOT NULL,
    month_name      TEXT NOT NULL,
    year_month      TEXT NOT NULL,
    day_of_week     TEXT NOT NULL,
    is_weekend      INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

CREATE TABLE dim_kenya_price_index (
    index_month     TEXT NOT NULL,
    is_latest_month INTEGER NOT NULL CHECK (is_latest_month IN (0, 1)),
    make            TEXT NOT NULL,
    vehicle_model   TEXT NOT NULL,
    listings_count  INTEGER NOT NULL,
    median_kes      REAL NOT NULL,
    p25_kes         REAL NOT NULL,
    p75_kes         REAL NOT NULL,
    iqr_spread_kes  REAL NOT NULL,
    iqr_spread_pct  REAL NOT NULL,
    mom_change_pct  REAL,
    data_layer      TEXT NOT NULL,
    PRIMARY KEY (index_month, vehicle_model)
);

-- ----------------------------------------------------------------------------
-- 3. FACT TABLE (1)
-- ----------------------------------------------------------------------------
CREATE TABLE fact_vehicle_sales (
    order_id                  TEXT PRIMARY KEY,
    vin                       TEXT NOT NULL,
    rep_id                    TEXT NOT NULL,
    date_key                  INTEGER NOT NULL,
    sale_date                 TEXT NOT NULL,
    state                     TEXT NOT NULL,
    seller                    TEXT NOT NULL,
    vehicle_age               INTEGER NOT NULL,
    age_band                  TEXT NOT NULL,
    condition_grade           REAL NOT NULL CHECK (condition_grade >= 1.0 AND condition_grade <= 5.0),
    condition_band            TEXT NOT NULL,
    odometer                  REAL NOT NULL,
    mileage_pct_rank          REAL NOT NULL,
    mmr                       REAL NOT NULL CHECK (mmr >= 500),
    sellingprice              REAL NOT NULL CHECK (sellingprice >= 500),
    peer_avg_mmr              REAL NOT NULL,
    peer_avg_sellingprice     REAL NOT NULL,
    expected_price_usd        REAL NOT NULL,
    model_residual_usd        REAL NOT NULL,
    pricing_variance_usd      REAL NOT NULL,
    margin_leakage_usd        REAL NOT NULL CHECK (margin_leakage_usd >= 0),
    price_realization_pct     REAL NOT NULL,
    deal_pricing_tier         TEXT NOT NULL,
    effective_commission_rate REAL NOT NULL,
    rep_commission_usd        REAL NOT NULL,
    FOREIGN KEY (vin)      REFERENCES dim_vehicle(vin),
    FOREIGN KEY (rep_id)   REFERENCES dim_sales_rep(rep_id),
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key)
);

-- ----------------------------------------------------------------------------
-- 4. PRODUCTION EXECUTIVE VIEWS (5)
-- ----------------------------------------------------------------------------

-- VIEW 1: Margin Leakage & Pricing Discipline by Sales Rep (with Team Benchmarks)
CREATE VIEW vw_rep_margin_leakage AS
WITH rep_agg AS (
    SELECT
        r.rep_id,
        r.rep_name,
        r.regional_hub,
        r.simulated_profile_tier,
        r.monthly_unit_quota,
        r.monthly_gmv_quota_usd,
        COUNT(f.order_id)                                                       AS total_deals,
        ROUND(SUM(f.sellingprice), 2)                                           AS total_gmv_usd,
        ROUND(SUM(f.mmr), 2)                                                    AS total_mmr_usd,
        ROUND(100.0 * SUM(f.sellingprice) / NULLIF(SUM(f.mmr), 0), 2)           AS weighted_realization_pct,
        ROUND(SUM(f.pricing_variance_usd), 2)                                   AS net_pricing_variance_usd,
        ROUND(SUM(f.margin_leakage_usd), 2)                                     AS gross_margin_leakage_usd,
        ROUND(100.0 * SUM(CASE WHEN f.price_realization_pct < 0.92 THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                                AS severe_leakage_deal_pct,
        ROUND(AVG(f.condition_grade), 2)                                        AS avg_condition_grade,
        ROUND(SUM(f.rep_commission_usd), 2)                                     AS total_commission_usd
    FROM fact_vehicle_sales f
    JOIN dim_sales_rep r ON f.rep_id = r.rep_id
    GROUP BY r.rep_id, r.rep_name, r.regional_hub, r.simulated_profile_tier,
             r.monthly_unit_quota, r.monthly_gmv_quota_usd
)
SELECT
    rep_id,
    rep_name,
    regional_hub,
    simulated_profile_tier,
    total_deals,
    total_gmv_usd,
    weighted_realization_pct,
    ROUND(weighted_realization_pct - AVG(weighted_realization_pct) OVER (), 2)  AS realization_vs_team_pp,
    net_pricing_variance_usd,
    gross_margin_leakage_usd,
    ROUND(gross_margin_leakage_usd / NULLIF(total_deals, 0), 2)                 AS avg_leakage_per_deal_usd,
    severe_leakage_deal_pct,
    avg_condition_grade,
    total_commission_usd,
    DENSE_RANK() OVER (ORDER BY gross_margin_leakage_usd DESC)                  AS leakage_risk_rank
FROM rep_agg;

-- VIEW 2: Inspection Grade Price Uplift & Leakage Elasticity
CREATE VIEW vw_inspection_grade_uplift AS
WITH grade_stats AS (
    SELECT
        condition_band,
        COUNT(order_id)                                                         AS deals,
        ROUND(AVG(condition_grade), 2)                                          AS avg_grade,
        ROUND(AVG(odometer), 0)                                                 AS avg_odometer,
        ROUND(AVG(mmr), 2)                                                      AS avg_mmr_usd,
        ROUND(AVG(sellingprice), 2)                                             AS avg_selling_price_usd,
        ROUND(100.0 * SUM(sellingprice) / NULLIF(SUM(mmr), 0), 2)               AS weighted_realization_pct,
        ROUND(AVG(pricing_variance_usd), 2)                                     AS avg_variance_per_deal_usd,
        ROUND(SUM(margin_leakage_usd) / 1000000.0, 2)                           AS total_leakage_usd_m
    FROM fact_vehicle_sales
    GROUP BY condition_band
),
baseline AS (
    SELECT avg_selling_price_usd AS base_price, weighted_realization_pct AS base_realization
    FROM grade_stats
    WHERE condition_band = 'Grade C (<2.5)'
)
SELECT
    g.condition_band,
    g.deals,
    g.avg_grade,
    g.avg_odometer,
    g.avg_mmr_usd,
    g.avg_selling_price_usd,
    g.weighted_realization_pct,
    ROUND(g.weighted_realization_pct - b.base_realization, 2)                   AS realization_uplift_vs_c_pp,
    ROUND(g.avg_selling_price_usd - b.base_price, 2)                            AS closing_price_premium_vs_c_usd,
    g.avg_variance_per_deal_usd,
    g.total_leakage_usd_m
FROM grade_stats g
CROSS JOIN baseline b
ORDER BY g.avg_grade DESC;

-- VIEW 3: True Calendar Rolling 30-Day Quota Attainment by Rep
CREATE VIEW vw_rolling_30d_quota_attainment AS
WITH daily_rep AS (
    SELECT
        f.rep_id,
        r.rep_name,
        r.regional_hub,
        r.simulated_profile_tier,
        r.monthly_unit_quota,
        r.monthly_gmv_quota_usd,
        f.sale_date,
        CAST(julianday(f.sale_date) AS INTEGER)                                 AS julian_day,
        COUNT(f.order_id)                                                       AS daily_units,
        SUM(f.sellingprice)                                                     AS daily_gmv_usd,
        SUM(f.mmr)                                                              AS daily_mmr_usd,
        SUM(f.margin_leakage_usd)                                               AS daily_leakage_usd
    FROM fact_vehicle_sales f
    JOIN dim_sales_rep r ON f.rep_id = r.rep_id
    GROUP BY f.rep_id, r.rep_name, r.regional_hub, r.simulated_profile_tier,
             r.monthly_unit_quota, r.monthly_gmv_quota_usd, f.sale_date
),
rolling_30d AS (
    SELECT
        rep_id,
        rep_name,
        regional_hub,
        simulated_profile_tier,
        sale_date,
        monthly_unit_quota,
        monthly_gmv_quota_usd,
        SUM(daily_units) OVER (
            PARTITION BY rep_id
            ORDER BY julian_day
            RANGE BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                                                       AS rolling_30d_units,
        ROUND(SUM(daily_gmv_usd) OVER (
            PARTITION BY rep_id
            ORDER BY julian_day
            RANGE BETWEEN 29 PRECEDING AND CURRENT ROW
        ), 2)                                                                   AS rolling_30d_gmv_usd,
        SUM(daily_mmr_usd) OVER (
            PARTITION BY rep_id
            ORDER BY julian_day
            RANGE BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                                                       AS rolling_30d_mmr_usd,
        ROUND(SUM(daily_leakage_usd) OVER (
            PARTITION BY rep_id
            ORDER BY julian_day
            RANGE BETWEEN 29 PRECEDING AND CURRENT ROW
        ), 2)                                                                   AS rolling_30d_leakage_usd
    FROM daily_rep
)
SELECT
    rep_id,
    rep_name,
    regional_hub,
    simulated_profile_tier,
    sale_date,
    rolling_30d_units,
    monthly_unit_quota,
    ROUND(100.0 * rolling_30d_units / NULLIF(monthly_unit_quota, 0), 2)         AS unit_quota_attainment_pct,
    rolling_30d_gmv_usd,
    monthly_gmv_quota_usd,
    ROUND(100.0 * rolling_30d_gmv_usd / NULLIF(monthly_gmv_quota_usd, 0), 2)    AS gmv_quota_attainment_pct,
    ROUND(100.0 * rolling_30d_gmv_usd / NULLIF(rolling_30d_mmr_usd, 0), 2)      AS rolling_30d_realization_pct,
    rolling_30d_leakage_usd
FROM rolling_30d;

-- VIEW 4: Depreciation Curve & KEBS 5-8 Year Import Sweet Spot
CREATE VIEW vw_depreciation_kebs_sweet_spot AS
SELECT
    age_band,
    COUNT(order_id)                                                             AS deals,
    ROUND(AVG(vehicle_age), 1)                                                  AS avg_age_yrs,
    ROUND(AVG(odometer), 0)                                                     AS avg_odometer,
    ROUND(AVG(condition_grade), 2)                                              AS avg_condition_grade,
    ROUND(AVG(mmr), 2)                                                          AS avg_mmr_usd,
    ROUND(AVG(sellingprice), 2)                                                 AS avg_closing_price_usd,
    ROUND(100.0 * SUM(sellingprice) / NULLIF(SUM(mmr), 0), 2)                   AS weighted_realization_pct,
    ROUND(SUM(margin_leakage_usd) / 1000000.0, 2)                               AS leakage_usd_m
FROM fact_vehicle_sales
GROUP BY age_band
ORDER BY avg_age_yrs ASC;

-- VIEW 5: Kenya Dec 2026 Market Benchmarks (P25-P75 Corridor & MoM Surge)
CREATE VIEW vw_kenya_market_benchmarks AS
SELECT
    index_month,
    make,
    vehicle_model,
    listings_count,
    ROUND(median_kes / 1000000.0, 2)                                            AS median_kes_m,
    ROUND(p25_kes / 1000000.0, 2)                                               AS p25_kes_m,
    ROUND(p75_kes / 1000000.0, 2)                                               AS p75_kes_m,
    ROUND(iqr_spread_kes / 1000000.0, 2)                                        AS iqr_spread_kes_m,
    ROUND(iqr_spread_pct * 100.0, 1)                                            AS iqr_spread_pct,
    mom_change_pct
FROM dim_kenya_price_index
WHERE is_latest_month = 1
ORDER BY listings_count DESC;
