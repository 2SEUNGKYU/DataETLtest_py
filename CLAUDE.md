# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Setup
python -m venv .venv
source .venv/Scripts/activate  # Windows Git Bash
pip install -r requirements.txt

# Run full pipeline
python src/run_all.py

# Run individual steps
python src/step1_sms_merged.py
python src/step2_noon_mapping.py
python src/step3_env_mapping.py
python src/step4_env_mapping_iqr.py
python src/step5_db_route_combined.py

# Quick test
python src/quick_test.py
```

## Architecture

**Purpose:** Maritime shipping data ETL pipeline for the ship "HMM Oslo", processing sensor and environmental data from bronze to silver Delta Lake layers in Databricks.

**Tech stack:** PySpark (Databricks Connect 16.4.13), Azure Functions, Delta Lake (Unity Catalog), CDS API for climate data.

### Data Flow

```
Bronze Sources                Pipeline Steps              Silver Output
─────────────                 ──────────────              ─────────────
sms_oslo (XLSX)  ──┐
sms_oslo_filezilla ─┤ Step1: SMS Merge ──► sms_merged
noon_oslo ──────────┘        │
                       Step2: Noon Map ──► noon_mapping
                             │
                  CDS OPER ──┤ Step3: Env Map ──► env_mapping
                  CDS WAVE ──┘        │
                                Step4: IQR Clean ──► env_yearly_mapping_cleaned_2
                                      │
                                Step5: Route Combine ──► db_route_combined
```

Step 0 (cleanup) runs first to drop all previous outputs from DBFS/Volumes and Unity Catalog before reprocessing.

### Key Modules

- **`src/config.py`** — All table names, catalog/schema paths (`silver.eco_friendly`), and `TEST_SHIP = "HMM Oslo"`. Change constants here to target different ships/schemas.
- **`src/dbx_spark.py`** — Creates the `DatabricksSession` (remote Databricks Connect). Requires `DATABRICKS_HOST` and `DATABRICKS_TOKEN` env vars.
- **`src/run_all.py`** — Orchestrates steps sequentially; called by `function_app.py` HTTP trigger.
- **`src/fs_compat.py`** — Thin wrappers for local filesystem ops used across steps.

### Data Transformations (Step 1 is the most complex)

- Column normalization: special chars/spaces → underscores
- Korean AM/PM (`오전`/`오후`) timestamp parsing to UTC
- DM (Degree-Minute) → decimal degree conversion for lat/lon
- Domain-specific outlier rules (fuel=65535→null, RPM≤100, draft 2–30m, etc.)
- IMO number lookup joined from `ship_master` table

### Catalog Structure

```
bronze.eco_friendly.sms_oslo            # Raw XLSX sensor data
bronze.eco_friendly.sms_oslo_filezilla  # Raw CSV sensor data
bronze.eco_friendly.noon_oslo           # Daily noon observations
ship_master                             # Ship registry (IMO lookup)

silver.eco_friendly.sms_merged
silver.eco_friendly.noon_mapping
silver.eco_friendly.env_mapping
silver.eco_friendly.env_yearly_mapping_cleaned_2
silver.eco_friendly.db_route_combined
```

### Entry Point

`src/run_all.py` orchestrates all steps sequentially. Requires `DATABRICKS_HOST` and `DATABRICKS_TOKEN` environment variables.
