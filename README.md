# Automotive Pricing Intelligence & Frontline Deal Desk (2026)
### Combating Margin Leakage, Inspection-Adjusted Valuation & Sales Rep Performance

[![PySpark](https://img.shields.io/badge/Big%20Data-PySpark%20%2B%20Docker-2D1457?style=for-the-badge)](notebooks/01_pyspark_etl_valuation.py)
[![SQLite](https://img.shields.io/badge/Data%20Warehouse-SQLite%20Star%20Schema-5A2DA8?style=for-the-badge)](sql/01_schema_and_views.sql)
[![Power BI](https://img.shields.io/badge/Operational%20BI-Power%20BI%20Deal%20Desk-9B5DE5?style=for-the-badge)](https://app.powerbi.com/view?r=eyJrIjoiMmQ3YTllMzUtNzRjZC00OGJiLThlMzAtN2Y1NDljNDlmNjRlIiwidCI6IjczMDhhOTEyLWVlZWItNDRlMi05NTNhLTdlZWI3Njg1ZmU0MiJ9&pageName=f20081ed838070e4ccc0)
[![MLlib](https://img.shields.io/badge/Valuation%20Model-PySpark%20MLlib%20R%C2%B2%3D0.9774-2D1457?style=for-the-badge)](notebooks/01_pyspark_etl_valuation.py)

> **[Launch Live Interactive Power BI Deal Desk (No Sign-In Required) →](https://app.powerbi.com/view?r=eyJrIjoiMmQ3YTllMzUtNzRjZC00OGJiLThlMzAtN2Y1NDljNDlmNjRlIiwidCI6IjczMDhhOTEyLWVlZWItNDRlMi05NTNhLTdlZWI3Njg1ZmU0MiJ9&pageName=f20081ed838070e4ccc0)**  
> *Opens directly on the Home Hub. Navigate all 4 pages via the top arrow bar, right-click any sales rep on Page 2 to drill through to their ledger, and stress-test live buyer discounts and reconditioning costs on Page 3.*

---

## 1. The Commercial Problem (Why This System Exists)

Used-car dealerships and automotive marketplaces rarely bleed margin because of a lack of sales volume—they bleed margin because **headline portfolio averages mask severe deal-level discounting**.

In late 2026, Kenya's used-car sector is facing acute pricing pressure: December 2026 median asking prices surged sharply across liquid models (Toyota Land Cruiser Prado **+8.6% MoM** to **KES 7.10M**, Toyota Harrier **+11.2% MoM** to **KES 3.77M**, Mazda CX-5 **+25.9% MoM** to **KES 3.26M**), while KEBS's rolling 8-year import age limit tightens from 2019+ models to 2020+ in January 2027. Under rising acquisition costs, frontline teams operating on unit-volume quotas default to price concessions to close deals—silently eroding gross profit.

This project builds an end-to-end **Revenue Operations & Pricing Intelligence platform** answering four executive questions:
1. **Where is cash leaking?** Which pricing tiers, vehicle ages, and inspection grades drive below-fair-value (`MMR`) margin erosion?
2. **What is inspection quality actually worth?** Holding market benchmark (`MMR`), mileage, and age constant, how much closing-price alpha does a higher inspection grade command?
3. **Who is protecting margin vs. buying volume with discounts?** How do we separate high-discipline *Margin Protectors* from *Volume Discounters* using `REMOVEFILTERS` team benchmarks and rolling 30-day GMV quota attainment?
4. **How do we stop bad deals *before* they close?** How do we arm frontline sales associates with a live Deal Desk that computes condition-adjusted ML fair value, net unit margin, and personal commission impact before approving a floor discount?

---

## 2. Executive Impact Snapshot

| Commercial Metric | Audited Result | Strategic & Unit-Economics Implication |
| :--- | :--- | :--- |
| **Cleaned Empirical Scale** | **536,030 Deals** (`$7.50B` GMV) | Built from 558,837 raw Manheim transactions (`528,041` unique VINs) |
| **Portfolio Price Realization** | **99.0% of MMR** | Masks massive hidden discounting when viewed without leakage segmentation |
| **Gross Margin Leakage (<MMR)** | **$320.49M** | **73.7% ($236.07M)** comes from just **22.8% of deals** closing `<92%` MMR |
| **ML Inspection Grade Alpha** | **+$931.46 / +1.0 Grade Pt** | PySpark MLlib model (`R² = 0.9774`, `RMSE = $1,454`) holding MMR & mileage fixed |
| **Grade C Margin Black Hole** | **-$1,093.94 / Vehicle** | Grade C (`<2.5`) drives **37.5% ($120.11M)** of leakage (`85.4%` vs `102.2%` Grade A+) |
| **Sales Discipline Gap** | **7× Leakage Spread** | Volume Discounters burn **$24.45M/rep** (`92.3%` real.) vs **$3.49M/rep** (`104.6%`) for Protectors |
| **Kenya Dec 2026 Market Spread** | **KES 1.92M Prado IQR** | Wide P25–P75 asking corridors (`6.20M–8.12M` KES) highlight trim & condition pricing dispersion |

---

## 3. Interactive Operational BI Tour (4-Page App Architecture)

### Home Hub — Executive Landing & 3-Layer Governance Portal
![Home Hub](images/00_home_hub.png)

### Page 1 — Executive Pricing & Margin Arbitrage Overview
Diagnoses depreciation and odometer decay across vehicle age bands (highlighting the **5–8 Year KEBS Import Sweet Spot**), exposes the **+16.8 pp** realization swing between Grade C and Grade A+ inventory, and benchmarks Kenya's Top 10 liquid models in KES (GariSpec Dec 2026).
![Executive Pricing Overview](images/01_executive_pricing.png)

### Page 2 — Frontline Sales Team Command Center
Benchmarks 30 regional sales associates across Nairobi, Mombasa, and Kisumu hubs using `REMOVEFILTERS` DAX measures. Surfaces the **Unit vs. Revenue Commission Trap**: *Volume Discounters* close virtually identical deal volume to *Margin Protectors* yet generate **7× higher dollar leakage** and fall short on Rolling 30-Day GMV quota attainment (`80%–86%` vs `97%–101%`).
![Frontline Sales Command Center](images/02_sales_command.png)

### Page 3 — Live Frontline Deal Desk & What-If Negotiation Simulator
Drill through directly from any rep on Page 2—or search any `Order ID` or `VIN`—to inspect empirical `MMR`, **PySpark MLlib Condition-Adjusted Expected Price**, and the **ML Negotiation Residual**. Interactive **Buyer Discount % (`0%–12%`)** and **Reconditioning Cost (`$0–$3,000` in `$50` steps)** sliders calculate live Net Deal Margin, Rep Commission Payout Impact, and automated **`BLOCKED: Manager Override Required`** guardrails before a concession is signed off.
![Frontline Deal Desk Simulator](images/03_deal_desk_simulator.png)

---

## 4. Data Cleaning & Engineering Rigor (Production Traps Caught & Solved)

Real commercial data is messy—and silent data defects destroy executive trust faster than a weak model. Every transformation was automated in Dockerized **PySpark** (`notebooks/01_pyspark_etl_valuation.py`) and verified through **12 hard `assert` quality gates** plus SQLite referential integrity checks:

1. **Quarantined 11,861 Shifted & Structurally Corrupt Rows:** Raw auction CSVs contain unescaped delimiter shifts where VINs, dates, and prices slide across columns. Enforced strict regex schema contracts (`17-char VIN`, `2-char state`, numeric `mmr`/`sellingprice`/`odometer`) before type casting.
2. **Resolved the Dual Condition-Scale Anomaly:** Raw `condition` values silently mix a `1–5` whole-number rating with a `10–49` Manheim decile scale (`1.0–4.9`). Normalized both cleanly onto a unified `1.0–5.0` inspection grade scale—validated by Assertion #9.
3. **Normalized Timezone-Polluted Sale Dates:** Extracted canonical calendar dates immune to mixed `PST`/`PDT`/`EST` string offsets and generated a contiguous `dim_date` calendar (`560` days).
4. **Caught a Live Primary Key Truncation Bug via Automated Testing:** During initial Spark execution, **Assertion #3 (`FAIL A3: Duplicate order_id`)** caught a real `F.lpad(..., 4, "0")` right-truncation collision on peak auction days exceeding 10,000 transactions. Widening sequence padding to 6 digits (`ORD-YYYYMMDD-000001`) resolved the collision before any corrupted key could enter SQLite or Power BI.
5. **Prevented Star Schema Fan-Out (`536,030` Deals vs `528,041` Unique VINs):** Because vehicles can be re-auctioned across dates, `order_id` serves as the unique Fact PK while `dim_vehicle` deduplicates to one canonical record per `vin`—enforcing clean `1:*` cardinality (`PRAGMA foreign_key_check = 0 violations`).
6. **Eliminated Quota & Tail-Month KPI Distortions:** Dynamically calibrated monthly unit and GMV quotas in `dim_sales_rep` to active trading-month throughput, and anchored Power BI's Rolling 30-Day GMV Attainment DAX to the latest full trading day (`>= 500` daily deals) so sparse dataset tail dates never artificially depress rep scorecards.

### 5-Table Star Schema & Disconnected Benchmark Boundary (Power BI Model View)
![Star Schema Model View](images/04_star_schema_model.png)

---

## 5. Transparent 3-Layer Hybrid Data Architecture

| Layer | Data Source | Role in Deal Desk | Strict Analytical Boundary |
| :--- | :--- | :--- | :--- |
| **Layer 1: Empirical Pricing Core** | Kaggle Manheim Vehicle Sales (`536,030` cleaned deals) | Scale-invariant pricing realization %, depreciation curves, inspection uplift & PySpark MLlib valuation residuals | **No flat FX conversion applied to KES** (Kenyan import duties, CRSP, excise & VAT break linear USD→KES scaling) |
| **Layer 2: Live Kenya Benchmarks** | GariSpec Car Price Index (`Nov & Dec 2026` CSVs, `59` model-month rows) | Real Kenyan KES median asking prices, MoM inflation, & P25–P75 market corridors | Intentionally **disconnected** in Power BI Model View; explicitly distinguishes retail *asking* price from closed *clearing* price |
| **Layer 3: Modeled Commercial Desk** | Engineered in PySpark & SQL (`30` reps, `4` Kenyan hubs, calibrated quotas, `Order_ID`s) | Enables Sales Ops coaching quadrants, quota attainment, & searchable Deal Desk lookup | Deterministic hash routing (`seed=42`) with **zero mutation** to empirical selling prices or MMR |

---

## 6. Commercial Findings & RevOps Playbook

### 1. Re-Architect Frontline Incentives Away From Pure Unit Volume
SQL View 3 (`vw_rolling_30d_quota_attainment`) proves that unit-only targets reward value destruction: Margin Protector **Felix Kiprop** achieved `93.7%` unit attainment while surpassing revenue quota at **`101.0%` GMV attainment** (`103.9%` realization). Meanwhile, Volume Discounters hit comparable unit pace (`86%–92%`) while missing GMV quota (`80%–86%`) and leaking **$24.4M+ per rep**.  
**Action:** Tie commission accelerators to price realization tiers (`+20%` accelerator at `>=100%` MMR; `-25%` penalty below `92%` MMR—already live in the Page 3 simulator).

### 2. Deploy Reconditioning Capital Where Inspection Alpha Beats Cost
Holding MMR and mileage constant, our PySpark MLlib model quantifies **+$931.46 in closing price per +1.0 inspection grade point**. Moving a distressed **Grade C** unit (`85.4%` realization, `-$1,094` variance) up to **Grade B/A** (`97.2%–101.1%` realization) via targeted `$450–$800` cosmetic/mechanical reconditioning yields immediate positive unit ROI.  
**Action:** Require a Deal Desk reconditioning check on every Grade `<3.0` intake before listing.

![Inspection Grade Price Realization](images/eda_condition_grade_uplift.png)

### 3. Enforce Real-Time Guardrails on the 22.8% Severe Leakage Tail
Because **73.7% ($236.07M)** of all below-MMR cash leakage occurs in deals closing under `92%` MMR, eliminating unstructured discounting does not require slowing down the entire sales floor—only gating the bottom quintile.  
**Action:** Require manager override whenever simulated realization breaches floor guardrails or Net Deal Margin turns negative after buyer discounts and reconditioning.

![Depreciation and Mileage Decay Curve](images/eda_depreciation_mileage_curve.png)

---

## 7. Technical Stack & Repository Structure

* **Big Data ETL & ML Modeling:** Docker (`jupyter/pyspark-notebook`), PySpark SQL, Spark Window Functions (`PERCENT_RANK`, `AVG OVER PARTITION`), PySpark MLlib (`LinearRegression`), Matplotlib
* **Relational Warehouse:** SQLite3 (`auto_deal_desk.db`, 5-table Star Schema, 6 analytical indexes, 5 executive SQL views including calendar-range `RANGE BETWEEN 29 PRECEDING` rolling 30-day attainment)
* **Operational BI:** Power BI Desktop (Custom Deep Purple JSON theme with Alert Coral `#E63946` locked exclusively to risk signals, `_Measures` DAX architecture, `REMOVEFILTERS`, What-If Parameters, Searchable Slicers, Bookmarks & Drillthrough)

```text
├── notebooks/
│   └── 01_pyspark_etl_valuation.py     # Dockerized PySpark ETL, MLlib model & 12 automated assertions
├── sql/
│   ├── 01_schema_and_views.sql         # 5-table Star Schema DDL & 5 production executive SQL views
│   └── 02_build_and_verify_db.py       # Quota calibration, SQLite warehouse build & FK integrity checks
├── powerbi/
│   ├── purple_deal_desk_theme.json     # Custom Deep Purple & White executive JSON theme
│   └── kenya_auto_pricing_deal_desk.pbix
├── images/                             # Dashboard PNGs, Star Schema Model View & PySpark EDA visuals
└── data/                               # Raw & processed files excluded via .gitignore (reproducible via scripts)
```

### Reproducing the Pipeline Locally
```bash
# 1. Stage 2 — Run Dockerized PySpark ETL, ML Valuation & 12 Automated Assertions
MSYS_NO_PATHCONV=1 docker run --rm \
  -v "$(pwd -W):/home/jovyan/work" -w /home/jovyan/work \
  -e PYSPARK_PYTHON=/opt/conda/bin/python \
  jupyter/pyspark-notebook \
  spark-submit --master "local[*]" --driver-memory 4g notebooks/01_pyspark_etl_valuation.py

# 2. Stage 3 — Build SQLite Star Schema Warehouse & Verify Executive SQL Views
python sql/02_build_and_verify_db.py
```

---

**Author:** Francis Wairimu — Commercial Sales Operations, Revenue Operations & Data Science  
*Bridging 7+ years of frontline Kenyan automotive, ISP, and telecom commercial execution with Big Data engineering, SQL warehousing, and operational BI.*
