import os
import sqlite3
import pandas as pd

PROC_DIR = "data/processed"
SQL_FILE = "sql/01_schema_and_views.sql"
DB_PATH = os.path.join(PROC_DIR, "auto_deal_desk.db")

print("=" * 76)
print("STAGE 3: SQLITE 5-TABLE STAR SCHEMA BUILD & EXECUTIVE SQL VERIFICATION")
print("=" * 76)
print(f"[INFO] SQLite engine version: {sqlite3.sqlite_version}")

# ----------------------------------------------------------------------------
# 1. CALIBRATE REP QUOTAS TO ACTUAL 30-DAY DATASET THROUGHPUT
# ----------------------------------------------------------------------------
fact_light = pd.read_csv(
    os.path.join(PROC_DIR, "fact_vehicle_sales.csv"),
    usecols=["rep_id", "sale_date", "sellingprice"]
)
fact_light["sale_date"] = pd.to_datetime(fact_light["sale_date"])
fact_light["year_month"] = fact_light["sale_date"].dt.to_period("M").astype(str)

# Identify full active trading months (>= 25,000 deals/month) so partial months don't distort quotas
month_vols = fact_light.groupby("year_month").size()
full_months = month_vols[month_vols >= 25000].index.tolist()
full_df = fact_light[fact_light["year_month"].isin(full_months)]

rep_monthly_pace = (
    full_df.groupby(["rep_id", "year_month"])
    .agg(units=("sellingprice", "size"), gmv=("sellingprice", "sum"))
    .reset_index()
)
team_median_units = rep_monthly_pace["units"].median()
team_median_gmv = rep_monthly_pace["gmv"].median()

print(f"[QUOTA CALIBRATION] Full trading months detected ({len(full_months)}): {full_months}")
print(f"[QUOTA CALIBRATION] Team median active monthly pace: {team_median_units:,.0f} units | ${team_median_gmv:,.0f} GMV")

# Tier quota multipliers around team median so attainment lands realistically (70%-130%)
tier_mult = {
    "Margin Protector":  1.05,
    "Core Performer":    0.95,
    "Volume Discounter": 1.15,
    "Developing Ramp":   0.78,
}

dim_rep = pd.read_csv(os.path.join(PROC_DIR, "dim_sales_rep.csv"))
# Preserve subtle per-rep quota variation using deterministic index offset
for idx, row in dim_rep.iterrows():
    mult = tier_mult[row["simulated_profile_tier"]] * (0.94 + ((idx % 5) * 0.03))
    dim_rep.at[idx, "monthly_unit_quota"] = int(round((team_median_units * mult) / 50.0) * 50)
    dim_rep.at[idx, "monthly_gmv_quota_usd"] = round((team_median_gmv * mult) / 250000.0) * 250000.0

dim_rep.to_csv(os.path.join(PROC_DIR, "dim_sales_rep.csv"), index=False)
print("[QUOTA CALIBRATION] Updated data/processed/dim_sales_rep.csv (Synced for SQLite & Power BI).")

# ----------------------------------------------------------------------------
# 2. CREATE SQLITE DATABASE & EXECUTE DDL + VIEWS
# ----------------------------------------------------------------------------
if os.path.exists(DB_PATH):
    os.remove(DB_PATH)

conn = sqlite3.connect(DB_PATH)
conn.execute("PRAGMA foreign_keys = ON;")
conn.execute("PRAGMA synchronous = OFF;")
conn.execute("PRAGMA journal_mode = MEMORY;")

with open(SQL_FILE, "r", encoding="utf-8") as f:
    conn.executescript(f.read())

# Load 4 Dimension tables first (strict FK order)
for table in ["dim_vehicle", "dim_sales_rep", "dim_date", "dim_kenya_price_index"]:
    df = pd.read_csv(os.path.join(PROC_DIR, f"{table}.csv"))
    df.to_sql(table, conn, if_exists="append", index=False, chunksize=50000)
    print(f"[LOAD] {table:<24} -> {len(df):>9,} rows")

# Stream fact_vehicle_sales in chunks for low RAM footprint
fact_rows = 0
for chunk in pd.read_csv(os.path.join(PROC_DIR, "fact_vehicle_sales.csv"), chunksize=75000):
    chunk.to_sql("fact_vehicle_sales", conn, if_exists="append", index=False)
    fact_rows += len(chunk)
print(f"[LOAD] {'fact_vehicle_sales':<24} -> {fact_rows:>9,} rows")

# Build analytical indexes AFTER bulk insert
print("[INDEX] Creating Star Schema join & query indexes...")
conn.executescript("""
CREATE INDEX idx_fact_vin          ON fact_vehicle_sales(vin);
CREATE INDEX idx_fact_rep_date     ON fact_vehicle_sales(rep_id, sale_date);
CREATE INDEX idx_fact_date_key     ON fact_vehicle_sales(date_key);
CREATE INDEX idx_fact_cond_band    ON fact_vehicle_sales(condition_band);
CREATE INDEX idx_fact_age_band     ON fact_vehicle_sales(age_band);
CREATE INDEX idx_fact_pricing_tier ON fact_vehicle_sales(deal_pricing_tier);
""")
conn.commit()

# ----------------------------------------------------------------------------
# 3. RELATIONAL INTEGRITY GATE
# ----------------------------------------------------------------------------
fk_errors = conn.execute("PRAGMA foreign_key_check;").fetchall()
assert len(fk_errors) == 0, f"FAIL: Found {len(fk_errors)} Foreign Key violations!"
print("\n[INTEGRITY GATE] PRAGMA foreign_key_check PASSED (0 violations across 536k+ rows).")

# ----------------------------------------------------------------------------
# 4. EXECUTIVE SQL VIEW VERIFICATION QUERIES
# ----------------------------------------------------------------------------
pd.set_option("display.max_columns", 20)
pd.set_option("display.width", 140)

print("\n=== VIEW 1: TOP 5 HIGHEST-LEAKAGE REPS vs. TOP 5 MARGIN PROTECTORS ===")
q1_risk = pd.read_sql_query("""
    SELECT leakage_risk_rank AS rank, rep_name, regional_hub, simulated_profile_tier AS tier,
           total_deals, weighted_realization_pct AS real_pct, realization_vs_team_pp AS vs_team_pp,
           ROUND(gross_margin_leakage_usd/1e6, 2) AS leakage_M, severe_leakage_deal_pct AS sev_pct
    FROM vw_rep_margin_leakage
    ORDER BY leakage_risk_rank ASC LIMIT 5;
""", conn)
print("-- Highest Leakage Risk (Coaching Priority) --")
print(q1_risk.to_string(index=False))

q1_best = pd.read_sql_query("""
    SELECT leakage_risk_rank AS rank, rep_name, regional_hub, simulated_profile_tier AS tier,
           total_deals, weighted_realization_pct AS real_pct, realization_vs_team_pp AS vs_team_pp,
           ROUND(gross_margin_leakage_usd/1e6, 2) AS leakage_M, severe_leakage_deal_pct AS sev_pct
    FROM vw_rep_margin_leakage
    ORDER BY weighted_realization_pct DESC LIMIT 5;
""", conn)
print("\n-- Top Margin Protectors --")
print(q1_best.to_string(index=False))

print("\n=== VIEW 2: INSPECTION GRADE PRICE UPLIFT ===")
q2 = pd.read_sql_query("SELECT * FROM vw_inspection_grade_uplift;", conn)
print(q2.to_string(index=False))

print("\n=== VIEW 3: ROLLING 30-DAY QUOTA ATTAINMENT (PEAK MONTH SNAPSHOT: 2015-05-31) ===")
q3 = pd.read_sql_query("""
    WITH latest_may AS (
        SELECT rep_id, MAX(sale_date) AS snap_date
        FROM vw_rolling_30d_quota_attainment
        WHERE sale_date <= '2015-05-31'
        GROUP BY rep_id
    )
    SELECT v.rep_name, v.simulated_profile_tier AS tier, v.sale_date,
           v.rolling_30d_units AS r30_units, v.monthly_unit_quota AS quota_u,
           v.unit_quota_attainment_pct AS unit_att_pct,
           v.gmv_quota_attainment_pct AS gmv_att_pct,
           v.rolling_30d_realization_pct AS r30_real_pct
    FROM vw_rolling_30d_quota_attainment v
    JOIN latest_may m ON v.rep_id = m.rep_id AND v.sale_date = m.snap_date
    ORDER BY v.unit_quota_attainment_pct DESC
    LIMIT 10;
""", conn)
print(q3.to_string(index=False))

print("\n=== VIEW 4: DEPRECIATION & KEBS 5-8 YR IMPORT SWEET SPOT ===")
q4 = pd.read_sql_query("SELECT * FROM vw_depreciation_kebs_sweet_spot;", conn)
print(q4.to_string(index=False))

print("\n=== VIEW 5: KENYA DEC 2026 MARKET BENCHMARKS (TOP 10 BY LISTINGS) ===")
q5 = pd.read_sql_query("SELECT * FROM vw_kenya_market_benchmarks LIMIT 10;", conn)
print(q5.to_string(index=False))

conn.close()
print(f"\n[DATABASE] Built cleanly at {DB_PATH} ({os.path.getsize(DB_PATH)/1e6:.1f} MB)")
print("STAGE 3 COMPLETE.")
