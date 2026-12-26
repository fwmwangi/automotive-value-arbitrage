import os
import glob
import shutil
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator

# ==============================================================================
# 0. INITIALIZE SPARK & THEME CONSTANTS
# ==============================================================================
spark = (
    SparkSession.builder
    .appName("KenyaAutoPricingDealDesk_Stage2")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

RAW_DIR = "data/raw"
PROC_DIR = "data/processed"
IMG_DIR = "images"
os.makedirs(PROC_DIR, exist_ok=True)
os.makedirs(IMG_DIR, exist_ok=True)

PURPLE_DEEP = "#2D1457"
PURPLE_PRIMARY = "#5A2DA8"
PURPLE_ACCENT = "#9B5DE5"
PURPLE_LIGHT = "#D8BBFF"
MUTED_GRAY = "#6E6A7C"
ALERT_CORAL = "#E63946"


def write_single_csv(df, target_path):
    tmp_dir = target_path + "_tmp"
    if os.path.exists(tmp_dir):
        shutil.rmtree(tmp_dir)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp_dir)
    part_file = glob.glob(os.path.join(tmp_dir, "part-*.csv"))[0]
    shutil.move(part_file, target_path)
    shutil.rmtree(tmp_dir)


print("=" * 72)
print("STAGE 2: PYSPARK BIG DATA ETL, VALUATION MODELING & QUALITY GATES")
print("=" * 72)

# ==============================================================================
# 1. INGEST LAYER 1 (558k EMPIRICAL TRANSACTIONS) & QUARANTINE CORRUPT ROWS
# ==============================================================================
raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "car_prices.csv"))
)

raw_count = raw_df.count()
print(f"[INGEST] Raw Kaggle rows loaded: {raw_count:,}")

# Quarantine shifted CSV rows using strict structural regex validation
valid_structure = (
    F.col("vin").rlike("^[A-Za-z0-9]{17}$")
    & F.col("state").rlike("^[A-Za-z]{2}$")
    & F.col("saledate").rlike(r"[A-Z][a-z]{2}\s+[A-Z][a-z]{2}\s+\d{2}\s+\d{4}")
    & F.col("year").rlike(r"^\d{4}$")
    & F.col("mmr").rlike(r"^\d+(\.\d+)?$")
    & F.col("sellingprice").rlike(r"^\d+(\.\d+)?$")
    & F.col("odometer").rlike(r"^\d+(\.\d+)?$")
    & F.col("condition").rlike(r"^\d+(\.\d+)?$")
)

struct_df = raw_df.filter(valid_structure)
shifted_or_null_dropped = raw_count - struct_df.count()
print(f"[CLEAN]  Dropped shifted / structurally corrupt / null-key rows: {shifted_or_null_dropped:,}")

# ==============================================================================
# 2. NORMALIZE DATES, DUAL CONDITION SCALE, TEXT CASING & OUTLIER GUARDRAILS
# ==============================================================================
clean_df = (
    struct_df
    # Extract 'Dec 16 2014' immune to PST/PDT/EST timezone string variations
    .withColumn("sale_date_str", F.regexp_extract(F.col("saledate"), r"([A-Z][a-z]{2}\s+\d{2}\s+\d{4})", 1))
    .withColumn("sale_date", F.to_date(F.col("sale_date_str"), "MMM dd yyyy"))
    .withColumn("model_year", F.col("year").cast(IntegerType()))
    .withColumn("mmr", F.col("mmr").cast(DoubleType()))
    .withColumn("sellingprice", F.col("sellingprice").cast(DoubleType()))
    .withColumn("odometer", F.col("odometer").cast(DoubleType()))
    .withColumn("condition_raw", F.col("condition").cast(DoubleType()))
    # Resolve Manheim dual condition scale: 1-5 -> 1.0-5.0; 10-50 -> 1.0-5.0
    .withColumn(
        "condition_grade",
        F.when((F.col("condition_raw") >= 1.0) & (F.col("condition_raw") <= 5.0), F.col("condition_raw"))
         .when((F.col("condition_raw") >= 10.0) & (F.col("condition_raw") <= 50.0), F.round(F.col("condition_raw") / 10.0, 1))
         .otherwise(F.lit(None))
    )
    # Standardize categoricals
    .withColumn("vin", F.upper(F.trim(F.col("vin"))))
    .withColumn("state", F.upper(F.trim(F.col("state"))))
    .withColumn("make_raw", F.initcap(F.trim(F.coalesce(F.col("make"), F.lit("Unknown")))))
    .withColumn(
        "make",
        F.when(F.col("make_raw").isin("Vw", "Volkswagen"), "Volkswagen")
         .when(F.col("make_raw").isin("Chev Truck", "Chevy"), "Chevrolet")
         .when(F.col("make_raw").isin("Mercedes-B", "Mercedes"), "Mercedes-Benz")
         .when(F.col("make_raw").isin("Landrover", "Land Rover"), "Land Rover")
         .when(F.col("make_raw") == "Bmw", "BMW")
         .when(F.col("make_raw") == "Gmc", "GMC")
         .otherwise(F.col("make_raw"))
    )
    .withColumn("model", F.initcap(F.trim(F.coalesce(F.col("model"), F.lit("Unknown")))))
    .withColumn("trim", F.initcap(F.trim(F.coalesce(F.col("trim"), F.lit("Base")))))
    .withColumn("body_raw", F.lower(F.trim(F.coalesce(F.col("body"), F.lit("other")))))
    .withColumn(
        "body_type",
        F.when(F.col("body_raw").contains("suv"), "SUV")
         .when(F.col("body_raw").contains("sedan"), "Sedan")
         .when(F.col("body_raw").contains("cab") | F.col("body_raw").contains("truck"), "Pickup Truck")
         .when(F.col("body_raw").contains("coupe"), "Coupe")
         .when(F.col("body_raw").contains("hatchback"), "Hatchback")
         .when(F.col("body_raw").contains("wagon"), "Wagon")
         .when(F.col("body_raw").contains("van"), "Van / Minivan")
         .when(F.col("body_raw").contains("convertible"), "Convertible")
         .otherwise("Other")
    )
    .withColumn(
        "transmission",
        F.when(F.lower(F.trim(F.col("transmission"))) == "manual", "Manual")
         .when(F.lower(F.trim(F.col("transmission"))) == "automatic", "Automatic")
         .otherwise("Unknown")
    )
    .withColumn("color", F.initcap(F.trim(F.when((F.col("color").isNull()) | (F.col("color") == "—"), "Unknown").otherwise(F.col("color")))))
    .withColumn("interior", F.initcap(F.trim(F.when((F.col("interior").isNull()) | (F.col("interior") == "—"), "Unknown").otherwise(F.col("interior")))))
    .withColumn("seller", F.initcap(F.trim(F.coalesce(F.col("seller"), F.lit("Unknown")))))
)

# Apply transparent commercial outlier guardrails & deduplicate exact re-ingested deals
clean_df = (
    clean_df
    .filter(F.col("sale_date").isNotNull())
    .filter(F.col("condition_grade").isNotNull())
    .filter((F.col("mmr") >= 500) & (F.col("sellingprice") >= 500))
    .filter((F.col("odometer") >= 100) & (F.col("odometer") <= 400000))
    .withColumn("price_realization_pct", F.round(F.col("sellingprice") / F.col("mmr"), 4))
    .filter((F.col("price_realization_pct") >= 0.30) & (F.col("price_realization_pct") <= 2.00))
    .dropDuplicates(["vin", "sale_date", "sellingprice"])
)

# Feature Engineering: Vehicle Age, KEBS 8-Year Lens, Pricing Variance & Condition Band
clean_df = (
    clean_df
    .withColumn("vehicle_age", F.greatest(F.lit(0), F.year(F.col("sale_date")) - F.col("model_year")))
    .withColumn(
        "age_band",
        F.when(F.col("vehicle_age") <= 2, "0-2 Yrs (Near New)")
         .when(F.col("vehicle_age") <= 4, "3-4 Yrs (Late Model)")
         .when(F.col("vehicle_age") <= 8, "5-8 Yrs (KEBS Import Sweet Spot)")
         .when(F.col("vehicle_age") <= 12, "9-12 Yrs (Post-Import Local)")
         .otherwise("13+ Yrs (Legacy)")
    )
    .withColumn(
        "condition_band",
        F.when(F.col("condition_grade") >= 4.5, "Grade A+ (4.5-5.0)")
         .when(F.col("condition_grade") >= 3.5, "Grade A (3.5-4.4)")
         .when(F.col("condition_grade") >= 2.5, "Grade B (2.5-3.4)")
         .otherwise("Grade C (<2.5)")
    )
    .withColumn("pricing_variance_usd", F.round(F.col("sellingprice") - F.col("mmr"), 2))
    .withColumn("margin_leakage_usd", F.when(F.col("pricing_variance_usd") < 0, F.abs(F.col("pricing_variance_usd"))).otherwise(F.lit(0.0)))
    .withColumn(
        "deal_pricing_tier",
        F.when(F.col("price_realization_pct") < 0.92, "Severe Leakage (<92% MMR)")
         .when(F.col("price_realization_pct") < 0.97, "Underpriced (92-97% MMR)")
         .when(F.col("price_realization_pct") <= 1.03, "Fair Value (97-103% MMR)")
         .otherwise("Overpriced / Premium (>103% MMR)")
    )
)

# ==============================================================================
# 3. SPARK WINDOW FUNCTIONS (DEPRECIATION & PEER BENCHMARKING)
# ==============================================================================
peer_win = Window.partitionBy("make", "body_type", "age_band")
mileage_rank_win = Window.partitionBy("make", "body_type", "age_band").orderBy("odometer")

clean_df = (
    clean_df
    .withColumn("peer_avg_mmr", F.round(F.avg("mmr").over(peer_win), 2))
    .withColumn("peer_avg_sellingprice", F.round(F.avg("sellingprice").over(peer_win), 2))
    .withColumn("mileage_pct_rank", F.round(F.percent_rank().over(mileage_rank_win), 4))
)

# ==============================================================================
# 4. PYSPARK MLLIB VALUATION MODEL (INSPECTION & MILEAGE MARGINAL IMPACT)
# ==============================================================================
assembler = VectorAssembler(
    inputCols=["mmr", "condition_grade", "odometer", "vehicle_age"],
    outputCol="features"
)
ml_df = assembler.transform(clean_df)

lr = LinearRegression(featuresCol="features", labelCol="sellingprice", regParam=0.01)
lr_model = lr.fit(ml_df)
pred_df = lr_model.transform(ml_df)

r2 = RegressionEvaluator(labelCol="sellingprice", predictionCol="prediction", metricName="r2").evaluate(pred_df)
rmse = RegressionEvaluator(labelCol="sellingprice", predictionCol="prediction", metricName="rmse").evaluate(pred_df)

coefs = lr_model.coefficients.toArray()
print("\n[ML VALUATION MODEL] sellingprice ~ mmr + condition_grade + odometer + vehicle_age")
print(f"  R-squared (R2):           {r2:.4f}")
print(f"  RMSE (USD):               ${rmse:,.2f}")
print(f"  Coef | MMR ($1):          +${coefs[0]:.4f}")
print(f"  Coef | +1.0 Grade Point:  +${coefs[1]:,.2f} holding MMR & mileage constant")
print(f"  Coef | +10,000 Miles:     ${coefs[2]*10000:,.2f} holding MMR & grade constant")
print(f"  Coef | +1 Year Age:       ${coefs[3]:,.2f} holding MMR, grade & mileage constant")

clean_df = (
    pred_df
    .withColumn("expected_price_usd", F.round(F.greatest(F.lit(500.0), F.col("prediction")), 2))
    .withColumn("model_residual_usd", F.round(F.col("sellingprice") - F.col("expected_price_usd"), 2))
    .drop("features", "prediction")
)

# ==============================================================================
# 5. LAYER 3: OPERATIONALLY MODELED SALES TEAM & ORDER_ID (ZERO PRICE MUTATION)
# ==============================================================================
# 30 Sales Associates across 4 Kenyan hubs with distinct operational archetypes
rep_specs = [
    # Margin Protectors (8 reps: REP-01 to REP-08)
    ("REP-01", "Amina Ochieng", "Nairobi - Westlands", "Margin Protector", 110, 1650000, 0.025, 34),
    ("REP-02", "Brian Kamau", "Nairobi - Westlands", "Margin Protector", 105, 1580000, 0.025, 29),
    ("REP-03", "Cynthia Wanjiku", "Nairobi - Kiambu Rd", "Margin Protector", 100, 1500000, 0.025, 31),
    ("REP-04", "David Mutua", "Mombasa - Nyali", "Margin Protector", 95, 1425000, 0.025, 26),
    ("REP-05", "Esther Nyambura", "Nairobi - Westlands", "Margin Protector", 115, 1725000, 0.028, 42),
    ("REP-06", "Felix Kiprop", "Nairobi - Kiambu Rd", "Margin Protector", 95, 1425000, 0.024, 24),
    ("REP-07", "Grace Achieng", "Mombasa - Nyali", "Margin Protector", 90, 1350000, 0.024, 22),
    ("REP-08", "Hassan Juma", "Kisumu - Milimani", "Margin Protector", 85, 1275000, 0.024, 28),
    # Core Performers (10 reps: REP-09 to REP-18)
    ("REP-09", "Irene Mwangi", "Nairobi - Westlands", "Core Performer", 100, 1450000, 0.022, 19),
    ("REP-10", "James Otieno", "Nairobi - Kiambu Rd", "Core Performer", 95, 1380000, 0.022, 18),
    ("REP-11", "Kelvin Njoroge", "Nairobi - Westlands", "Core Performer", 100, 1450000, 0.022, 21),
    ("REP-12", "Lydia Chebet", "Mombasa - Nyali", "Core Performer", 90, 1300000, 0.022, 17),
    ("REP-13", "Martin Kariuki", "Nairobi - Kiambu Rd", "Core Performer", 95, 1380000, 0.022, 20),
    ("REP-14", "Naomi Muthoni", "Kisumu - Milimani", "Core Performer", 85, 1220000, 0.021, 16),
    ("REP-15", "Oscar Barasa", "Nairobi - Westlands", "Core Performer", 100, 1450000, 0.022, 23),
    ("REP-16", "Purity Kilonzo", "Mombasa - Nyali", "Core Performer", 90, 1300000, 0.021, 15),
    ("REP-17", "Quentin Omondi", "Kisumu - Milimani", "Core Performer", 85, 1220000, 0.021, 14),
    ("REP-18", "Rachel Wambui", "Nairobi - Kiambu Rd", "Core Performer", 95, 1380000, 0.022, 19),
    # Volume Discounters (7 reps: REP-19 to REP-25)
    ("REP-19", "Samuel Maina", "Nairobi - Kiambu Rd", "Volume Discounter", 120, 1600000, 0.020, 25),
    ("REP-20", "Teresia Ndungu", "Nairobi - Westlands", "Volume Discounter", 125, 1680000, 0.020, 27),
    ("REP-21", "Umar Bakari", "Mombasa - Nyali", "Volume Discounter", 115, 1520000, 0.020, 22),
    ("REP-22", "Victor Onyango", "Nairobi - Kiambu Rd", "Volume Discounter", 120, 1600000, 0.020, 20),
    ("REP-23", "Winnie Cherono", "Kisumu - Milimani", "Volume Discounter", 105, 1400000, 0.019, 18),
    ("REP-24", "Xavier Githinji", "Nairobi - Westlands", "Volume Discounter", 130, 1750000, 0.020, 30),
    ("REP-25", "Yvonne Akinyi", "Mombasa - Nyali", "Volume Discounter", 110, 1480000, 0.019, 16),
    # Developing / Ramp Reps (5 reps: REP-26 to REP-30)
    ("REP-26", "Zachary Muriithi", "Nairobi - Kiambu Rd", "Developing Ramp", 70, 950000, 0.018, 6),
    ("REP-27", "Beatrice Wangari", "Mombasa - Nyali", "Developing Ramp", 65, 880000, 0.018, 5),
    ("REP-28", "Collins Kipchoge", "Kisumu - Milimani", "Developing Ramp", 60, 820000, 0.018, 4),
    ("REP-29", "Diana Moraa", "Nairobi - Westlands", "Developing Ramp", 75, 1020000, 0.018, 7),
    ("REP-30", "Elijah Rotich", "Kisumu - Milimani", "Developing Ramp", 60, 820000, 0.018, 3),
]

dim_sales_rep_pd = pd.DataFrame(
    rep_specs,
    columns=[
        "rep_id", "rep_name", "regional_hub", "simulated_profile_tier",
        "monthly_unit_quota", "monthly_gmv_quota_usd", "base_commission_rate", "tenure_months"
    ]
)
dim_sales_rep_pd["data_layer"] = "Layer 3: Operationally Modeled"
dim_sales_rep_df = spark.createDataFrame(dim_sales_rep_pd)

# Deterministic hash routing preserving 100% of empirical prices/MMR
h1 = F.pmod(F.abs(F.hash(F.col("vin"), F.col("sale_date"), F.lit(42))), F.lit(100))
h2 = F.abs(F.hash(F.col("vin"), F.col("sellingprice"), F.lit(99)))

# Route deal into an archetype bucket probabilistically by realization tier
rep_idx = (
    F.when(
        F.col("price_realization_pct") >= 1.01,
        F.when(h1 < 58, (h2 % 8) + 1)             # Margin Protectors (1..8)
         .when(h1 < 86, (h2 % 10) + 9)            # Core Performers (9..18)
         .when(h1 < 94, (h2 % 7) + 19)            # Volume Discounters (19..25)
         .otherwise((h2 % 5) + 26)                # Ramp (26..30)
    )
    .when(
        F.col("price_realization_pct") >= 0.96,
        F.when(h1 < 24, (h2 % 8) + 1)
         .when(h1 < 68, (h2 % 10) + 9)
         .when(h1 < 89, (h2 % 7) + 19)
         .otherwise((h2 % 5) + 26)
    )
    .otherwise(
        F.when(h1 < 7, (h2 % 8) + 1)
         .when(h1 < 27, (h2 % 10) + 9)
         .when(h1 < 84, (h2 % 7) + 19)
         .otherwise((h2 % 5) + 26)
    )
)

order_win = Window.partitionBy("date_key").orderBy("vin", "sellingprice")

enriched_df = (
    clean_df
    .withColumn("date_key", F.date_format(F.col("sale_date"), "yyyyMMdd").cast(IntegerType()))
    .withColumn("rep_id", F.concat(F.lit("REP-"), F.lpad(rep_idx.cast("string"), 2, "0")))
    .join(dim_sales_rep_df.select("rep_id", "base_commission_rate"), on="rep_id", how="left")
    # Commission adjusts +20% when realizing >=100% MMR and penalizes -25% on Severe Leakage (<92% MMR)
    .withColumn(
        "effective_commission_rate",
        F.when(F.col("price_realization_pct") >= 1.00, F.round(F.col("base_commission_rate") * 1.20, 4))
         .when(F.col("price_realization_pct") < 0.92, F.round(F.col("base_commission_rate") * 0.75, 4))
         .otherwise(F.col("base_commission_rate"))
    )
    .withColumn("rep_commission_usd", F.round(F.col("sellingprice") * F.col("effective_commission_rate"), 2))
    .withColumn("order_seq", F.row_number().over(order_win))
    .withColumn("order_id", F.concat(F.lit("ORD-"), F.col("date_key").cast("string"), F.lit("-"), F.lpad(F.col("order_seq").cast("string"), 6, "0")))
).cache()

# ==============================================================================
# 6. BUILD 5-TABLE STAR SCHEMA (FACT + 4 DIMENSIONS)
# ==============================================================================
# 6A. fact_vehicle_sales (lean transactional fact table)
fact_vehicle_sales_df = enriched_df.select(
    "order_id",
    "vin",
    "rep_id",
    "date_key",
    "sale_date",
    "state",
    "seller",
    "vehicle_age",
    "age_band",
    "condition_grade",
    "condition_band",
    "odometer",
    "mileage_pct_rank",
    "mmr",
    "sellingprice",
    "peer_avg_mmr",
    "peer_avg_sellingprice",
    "expected_price_usd",
    "model_residual_usd",
    "pricing_variance_usd",
    "margin_leakage_usd",
    "price_realization_pct",
    "deal_pricing_tier",
    "effective_commission_rate",
    "rep_commission_usd"
).cache()

# 6B. dim_vehicle (1 canonical row per unique VIN for strict 1:* Power BI cardinality)
vin_latest_win = Window.partitionBy("vin").orderBy(F.col("sale_date").desc(), F.col("order_id").desc())
dim_vehicle_df = (
    enriched_df
    .withColumn("rn", F.row_number().over(vin_latest_win))
    .filter(F.col("rn") == 1)
    .select("vin", "model_year", "make", "model", "trim", "body_type", "transmission", "color", "interior")
).cache()

# 6C. dim_date (contiguous daily calendar spanning min to max sale_date)
date_bounds = fact_vehicle_sales_df.agg(F.min("sale_date").alias("min_d"), F.max("sale_date").alias("max_d")).collect()[0]
date_range = pd.date_range(date_bounds["min_d"], date_bounds["max_d"], freq="D")
dim_date_pd = pd.DataFrame({"full_date": date_range})
dim_date_pd["date_key"] = dim_date_pd["full_date"].dt.strftime("%Y%m%d").astype(int)
dim_date_pd["year"] = dim_date_pd["full_date"].dt.year
dim_date_pd["quarter"] = "Q" + dim_date_pd["full_date"].dt.quarter.astype(str)
dim_date_pd["month_num"] = dim_date_pd["full_date"].dt.month
dim_date_pd["month_name"] = dim_date_pd["full_date"].dt.strftime("%b")
dim_date_pd["year_month"] = dim_date_pd["full_date"].dt.strftime("%Y-%m")
dim_date_pd["day_of_week"] = dim_date_pd["full_date"].dt.strftime("%a")
dim_date_pd["is_weekend"] = dim_date_pd["full_date"].dt.dayofweek.isin([5, 6]).astype(int)
dim_date_pd["full_date"] = dim_date_pd["full_date"].dt.strftime("%Y-%m-%d")
dim_date_df = spark.createDataFrame(dim_date_pd)

# 6D. dim_kenya_price_index (Layer 2: GariSpec Nov & Dec 2026 Empirical KES Index)
ke_files = sorted(glob.glob(os.path.join(RAW_DIR, "garispec-car-price-index-*.csv")))
ke_raw = spark.read.option("header", True).option("inferSchema", False).csv(ke_files)
dim_kenya_price_index_df = (
    ke_raw
    .withColumn("index_month", F.substring(F.trim(F.col("month")), 1, 7))
    .withColumn("vehicle_model", F.trim(F.col("model")))
    .withColumn(
        "make",
        F.when(F.col("vehicle_model").startswith("Land Rover"), "Land Rover")
         .otherwise(F.split(F.col("vehicle_model"), " ").getItem(0))
    )
    .withColumn("listings_count", F.col("cars").cast(IntegerType()))
    .withColumn("median_kes", F.col("median_kes").cast(DoubleType()))
    .withColumn("p25_kes", F.col("p25_kes").cast(DoubleType()))
    .withColumn("p75_kes", F.col("p75_kes").cast(DoubleType()))
    .withColumn("mom_change_pct", F.col("change_pct").cast(DoubleType()))
    .withColumn("iqr_spread_kes", F.round(F.col("p75_kes") - F.col("p25_kes"), 0))
    .withColumn("iqr_spread_pct", F.round((F.col("p75_kes") - F.col("p25_kes")) / F.col("median_kes"), 4))
    .withColumn("is_latest_month", F.when(F.col("index_month") == "2026-12", 1).otherwise(0))
    .withColumn("data_layer", F.lit("Layer 2: Empirical Kenya Index (GariSpec)"))
    .select(
        "index_month", "is_latest_month", "make", "vehicle_model",
        "listings_count", "median_kes", "p25_kes", "p75_kes",
        "iqr_spread_kes", "iqr_spread_pct", "mom_change_pct", "data_layer"
    )
).cache()

# ==============================================================================
# 7. AUTOMATED ASSERTION SUITE (12 PRODUCTION DATA QUALITY GATES)
# ==============================================================================
print("\n[QUALITY GATES] Executing 12 automated assertions...")

fact_count = fact_vehicle_sales_df.count()
veh_count = dim_vehicle_df.count()
rep_count = dim_sales_rep_df.count()
date_count = dim_date_df.count()
ke_count = dim_kenya_price_index_df.count()

# Assert 1: Big Data scale retained
assert fact_count > 450000, f"FAIL A1: Fact count too low ({fact_count})"

# Assert 2: Zero nulls in critical keys & financials
null_check = fact_vehicle_sales_df.filter(
    F.col("order_id").isNull() | F.col("vin").isNull() | F.col("rep_id").isNull()
    | F.col("date_key").isNull() | F.col("mmr").isNull() | F.col("sellingprice").isNull()
    | F.col("condition_grade").isNull() | F.col("odometer").isNull()
).count()
assert null_check == 0, f"FAIL A2: Found {null_check} critical nulls"

# Assert 3: Unique PK on fact_vehicle_sales
assert fact_vehicle_sales_df.select("order_id").distinct().count() == fact_count, "FAIL A3: Duplicate order_id"

# Assert 4: Unique PK on dim_vehicle
assert dim_vehicle_df.select("vin").distinct().count() == veh_count, "FAIL A4: Duplicate VIN in dim_vehicle"

# Assert 5: Exact 30 reps in dim_sales_rep
assert rep_count == 30 and dim_sales_rep_df.select("rep_id").distinct().count() == 30, "FAIL A5: Rep count != 30"

# Assert 6: Referential integrity fact -> dim_vehicle
orphan_vin = fact_vehicle_sales_df.join(dim_vehicle_df, "vin", "left_anti").count()
assert orphan_vin == 0, f"FAIL A6: {orphan_vin} orphan VINs"

# Assert 7: Referential integrity fact -> dim_sales_rep
orphan_rep = fact_vehicle_sales_df.join(dim_sales_rep_df, "rep_id", "left_anti").count()
assert orphan_rep == 0, f"FAIL A7: {orphan_rep} orphan rep_ids"

# Assert 8: Referential integrity fact -> dim_date
orphan_date = fact_vehicle_sales_df.join(dim_date_df, "date_key", "left_anti").count()
assert orphan_date == 0, f"FAIL A8: {orphan_date} orphan date_keys"

# Assert 9: Dual condition scale normalized to [1.0, 5.0]
cond_bounds = fact_vehicle_sales_df.agg(F.min("condition_grade"), F.max("condition_grade")).collect()[0]
assert cond_bounds[0] >= 1.0 and cond_bounds[1] <= 5.0, f"FAIL A9: Condition out of bounds {cond_bounds}"

# Assert 10: Financial & mileage guardrails
fin_bounds = fact_vehicle_sales_df.agg(F.min("mmr"), F.min("sellingprice"), F.min("odometer")).collect()[0]
assert fin_bounds[0] >= 500 and fin_bounds[1] >= 500 and fin_bounds[2] >= 100, f"FAIL A10: Guardrails violated {fin_bounds}"

# Assert 11: Price realization ratio bounds
real_bounds = fact_vehicle_sales_df.agg(F.min("price_realization_pct"), F.max("price_realization_pct")).collect()[0]
assert real_bounds[0] >= 0.30 and real_bounds[1] <= 2.00, f"FAIL A11: Realization bounds violated {real_bounds}"

# Assert 12: Kenya Price Index completeness & quartile ordering
ke_months = {r["index_month"] for r in dim_kenya_price_index_df.select("index_month").distinct().collect()}
ke_bad_iqr = dim_kenya_price_index_df.filter(
    (F.col("median_kes") <= 0) | (F.col("p25_kes") > F.col("median_kes")) | (F.col("median_kes") > F.col("p75_kes"))
).count()
assert {"2026-11", "2026-12"}.issubset(ke_months) and ke_bad_iqr == 0, f"FAIL A12: months={ke_months}, bad_iqr={ke_bad_iqr}"

print("ALL 12 AUTOMATED ASSERTIONS PASSED!")

# ==============================================================================
# 8. EXPORT PROCESSED STAR SCHEMA (CSV FOR SQLITE/POWER BI + PARQUET)
# ==============================================================================
print("\n[EXPORT] Writing 5-table Star Schema to data/processed/ ...")
write_single_csv(fact_vehicle_sales_df, os.path.join(PROC_DIR, "fact_vehicle_sales.csv"))
write_single_csv(dim_vehicle_df, os.path.join(PROC_DIR, "dim_vehicle.csv"))
dim_sales_rep_pd.to_csv(os.path.join(PROC_DIR, "dim_sales_rep.csv"), index=False)
dim_date_pd.to_csv(os.path.join(PROC_DIR, "dim_date.csv"), index=False)
write_single_csv(dim_kenya_price_index_df, os.path.join(PROC_DIR, "dim_kenya_price_index.csv"))

# Also save partitioned Parquet for Big Data archival
fact_vehicle_sales_df.write.mode("overwrite").parquet(os.path.join(PROC_DIR, "fact_vehicle_sales.parquet"))

# ==============================================================================
# 9. EXECUTIVE DIAGNOSTIC SUMMARY & PURPLE-THEMED EDA VISUALS
# ==============================================================================
summary = fact_vehicle_sales_df.agg(
    F.count("order_id").alias("deals"),
    F.sum("sellingprice").alias("total_gmv"),
    F.sum("mmr").alias("total_mmr"),
    F.sum("margin_leakage_usd").alias("gross_leakage"),
    F.avg("price_realization_pct").alias("avg_realization"),
    F.avg("condition_grade").alias("avg_grade")
).collect()[0]

print("\n=== EXECUTIVE KPI SNAPSHOT (CLEANED EMPIRICAL CORE) ===")
print(f"  Cleaned Deals (fact_vehicle_sales): {summary['deals']:,}")
print(f"  Unique Vehicles (dim_vehicle):      {veh_count:,}")
print(f"  Sales Reps (dim_sales_rep):         {rep_count}")
print(f"  Calendar Days (dim_date):           {date_count:,}")
print(f"  Kenya Index Rows (Nov + Dec 2026):  {ke_count}")
print(f"  Total GMV (USD):                    ${summary['total_gmv']:,.0f}")
print(f"  Avg Price Realization vs MMR:       {summary['avg_realization']*100:.2f}%")
print(f"  Gross Margin Leakage (Below MMR):   ${summary['gross_leakage']:,.0f}")
print(f"  Avg Inspection Grade (1-5):         {summary['avg_grade']:.2f}")

print("\n=== DEAL PRICING TIER DISTRIBUTION ===")
fact_vehicle_sales_df.groupBy("deal_pricing_tier").agg(
    F.count("*").alias("deals"),
    F.round(F.avg("price_realization_pct") * 100, 2).alias("avg_realization_pct"),
    F.round(F.sum("margin_leakage_usd") / 1e6, 2).alias("leakage_usd_M")
).orderBy("avg_realization_pct").show(truncate=False)

print("=== REP ARCHETYPE SEPARATION CHECK (FOR PAGE 2 QUADRANT) ===")
(
    fact_vehicle_sales_df.join(dim_sales_rep_df, "rep_id")
    .groupBy("simulated_profile_tier")
    .agg(
        F.countDistinct("rep_id").alias("reps"),
        F.round(F.count("*") / F.countDistinct("rep_id"), 0).alias("avg_deals_per_rep"),
        F.round(F.avg("price_realization_pct") * 100, 2).alias("avg_realization_pct"),
        F.round(F.sum("margin_leakage_usd") / F.countDistinct("rep_id") / 1e6, 2).alias("avg_leakage_M_per_rep")
    )
    .orderBy(F.desc("avg_realization_pct"))
    .show(truncate=False)
)

# Visual 1: Inspection Grade vs. Price Realization % (Deep Purple & Alert Coral)
cond_pd = (
    fact_vehicle_sales_df
    .withColumn("grade_bucket", F.round(F.col("condition_grade") * 2) / 2.0)
    .groupBy("grade_bucket")
    .agg(
        F.count("*").alias("deals"),
        (F.avg("price_realization_pct") * 100).alias("realization_pct"),
        F.avg("sellingprice").alias("avg_price")
    )
    .orderBy("grade_bucket")
    .toPandas()
)

fig, ax1 = plt.subplots(figsize=(10, 5.2), facecolor="#FFFFFF")
ax1.set_facecolor("#F8F7FC")
colors = [ALERT_CORAL if v < 97.0 else PURPLE_PRIMARY for v in cond_pd["realization_pct"]]
bars = ax1.bar(cond_pd["grade_bucket"].astype(str), cond_pd["realization_pct"], color=colors, width=0.62, edgecolor=PURPLE_DEEP, linewidth=0.6)
ax1.axhline(100.0, color=PURPLE_DEEP, linestyle="--", linewidth=1.2, label="100% Fair Market Value (MMR)")
ax1.set_ylim(75, 108)
ax1.set_title("Inspection Grade vs. Price Realization % (n = {:,} Empirical Sales)".format(fact_count), fontsize=13, fontweight="bold", color=PURPLE_DEEP, pad=14)
ax1.set_xlabel("Normalized Inspection Grade (1.0 - 5.0 Scale)", fontsize=10, color=MUTED_GRAY)
ax1.set_ylabel("Avg Price Realization (% of MMR)", fontsize=10, color=PURPLE_DEEP)
ax1.tick_params(colors=MUTED_GRAY)
for bar, val in zip(bars, cond_pd["realization_pct"]):
    ax1.text(bar.get_x() + bar.get_width()/2, val + 0.6, f"{val:.1f}%", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=PURPLE_DEEP)
ax1.legend(frameon=True, facecolor="#FFFFFF", edgecolor=PURPLE_LIGHT)
plt.tight_layout()
plt.savefig(os.path.join(IMG_DIR, "eda_condition_grade_uplift.png"), dpi=160)
plt.close()

# Visual 2: Depreciation & Mileage Decay by Vehicle Age (Highlighting 5-8 Yr KEBS Sweet Spot)
age_pd = (
    fact_vehicle_sales_df
    .filter(F.col("vehicle_age") <= 15)
    .groupBy("vehicle_age")
    .agg(
        F.avg("sellingprice").alias("avg_price"),
        F.avg("odometer").alias("avg_odometer"),
        F.count("*").alias("deals")
    )
    .orderBy("vehicle_age")
    .toPandas()
)

fig, ax1 = plt.subplots(figsize=(10, 5.2), facecolor="#FFFFFF")
ax1.set_facecolor("#F8F7FC")
ax1.axvspan(5, 8, color=PURPLE_LIGHT, alpha=0.35, label="KEBS 5-8 Yr Import Sweet Spot")
ax1.plot(age_pd["vehicle_age"], age_pd["avg_price"] / 1000.0, color=PURPLE_PRIMARY, marker="o", linewidth=2.5, label="Avg Closing Price ($K)")
ax1.set_title("Vehicle Depreciation & Mileage Decay Curve by Age (0-15 Years)", fontsize=13, fontweight="bold", color=PURPLE_DEEP, pad=14)
ax1.set_xlabel("Vehicle Age (Years)", fontsize=10, color=MUTED_GRAY)
ax1.set_ylabel("Avg Closing Price ($ Thousands)", fontsize=10, color=PURPLE_PRIMARY)
ax1.tick_params(colors=MUTED_GRAY)

ax2 = ax1.twinx()
ax2.plot(age_pd["vehicle_age"], age_pd["avg_odometer"] / 1000.0, color=PURPLE_ACCENT, linestyle="--", marker="s", linewidth=2.0, label="Avg Odometer (K Miles)")
ax2.set_ylabel("Avg Odometer (Thousands of Miles)", fontsize=10, color=PURPLE_ACCENT)
ax2.tick_params(colors=MUTED_GRAY)

lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper center", frameon=True, facecolor="#FFFFFF", edgecolor=PURPLE_LIGHT)
plt.tight_layout()
plt.savefig(os.path.join(IMG_DIR, "eda_depreciation_mileage_curve.png"), dpi=160)
plt.close()

print("\n[CHARTS] Saved Deep Purple EDA visuals to images/")
print("  - images/eda_condition_grade_uplift.png")
print("  - images/eda_depreciation_mileage_curve.png")

spark.stop()
print("\nSTAGE 2 COMPLETE.")
