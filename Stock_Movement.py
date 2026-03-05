#!/usr/bin/env python3
"""
Stock Movement ETL - robust version with centralized logging
"""
import os
import sys
from datetime import datetime

import pandas as pd
import numpy as np
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload
from BQ_Connection_MRO_Validation import *  # provides `client`

# -------------------------------------------------------------------
# CENTRALIZED LOGGING SETUP
# -------------------------------------------------------------------
logger = get_logger(__name__)
section(logger, "Stock Movement ETL Started")

def fail(msg, exc=None):
    logger.error(msg)
    if exc:
        logger.exception(exc)
    logger.error("Exiting with failure.")
    sys.exit(1)

# -------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------
def validate_columns(df, required_cols, df_name):
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise KeyError(f"Missing columns in {df_name}: {missing}")

# -------------------------------------------------------------------
# 1) Load Data from BigQuery
# -------------------------------------------------------------------
try:
    logger.info("⏳ Loading tables from BigQuery")
    q_HC  = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Historical_Consumption`;'
    q_MPD = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;'
    q_MI  = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;'
    q_WPMC = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;'

    df_HC  = client.query(q_HC).to_dataframe()
    df_MPD = client.query(q_MPD).to_dataframe()
    df_MI  = client.query(q_MI).to_dataframe()
    df_WPMC = client.query(q_WPMC).to_dataframe()

    df_info(logger, df_HC, "HC")
    df_info(logger, df_MPD, "MPD")
    df_info(logger, df_MI, "MI")
    df_info(logger, df_WPMC, "WP_Material_Code")
except Exception as e:
    fail("Failed to load tables from BigQuery.", e)

# -------------------------------------------------------------------
# 2) Clean & Validate
# -------------------------------------------------------------------
try:
    logger.info("🧹 Cleaning & validating datasets")

    def clean_df(df, name, material_col="Material"):
        df = df.copy()
        if material_col in df.columns:
            df[material_col] = df[material_col].astype(str).str.strip().str.lstrip("0")
        if "Plant" in df.columns:
            df["Plant"] = df["Plant"].astype(str).str.strip().str.lstrip("0")
            # keep only plant 2500 as earlier pipelines expect
            df = df[df["Plant"] == "2500"].copy()
        # avoid inplace warnings
        before = len(df)
        df = df.drop_duplicates().copy()
        logger.info(f"{name}: rows {before} -> {len(df)} after dedupe & filter")
        return df

    df_HC  = clean_df(df_HC, "Historical_Consumption")
    df_MPD = clean_df(df_MPD, "Material_Price_Data")
    df_MI  = clean_df(df_MI, "Material_Information")
    df_WPMC = clean_df(df_WPMC, "WP_Material_Code")

    # deduplicate lookups and report
    def dedup_lookup(df, name):
        dupes = df[df.duplicated(subset=["Material", "Plant"], keep=False)][["Material", "Plant"]]
        if not dupes.empty:
            warn_dupes(logger, dupes, ["Material", "Plant"], name)
            df = df.drop_duplicates(subset=["Material", "Plant"], keep="first").copy()
            logger.info(f"{name}: deduped to {len(df)} rows")
        return df

    df_MPD = dedup_lookup(df_MPD, "Material_Price_Data")
    df_MI  = dedup_lookup(df_MI, "Material_Information")

except Exception as e:
    fail("Error during cleaning & validation.", e)

# -------------------------------------------------------------------
# 3) Material Code Integration (Old→New Material Mapping)
# -------------------------------------------------------------------
try:
    logger.info("🔄 Applying old→new material mapping from WP_Material_Code")

    def apply_old_new_material_mapping(df, old_new_Material_Code_df):
        """
        Reusable function to apply old→new material mapping logic.
        """
        # Step 1: Keep only required columns
        mapper = old_new_Material_Code_df[["Material Number", "Old Material Number", "Plant code"]].copy()

        # Step 2: Filter for Plant 2500
        mapper_2500 = mapper.loc[mapper["Plant code"] == 2500].copy()
        mapper_2500.rename(
            columns={
                "Material Number": "New Material Number",
                "Old Material Number": "Original Material Number"
            },
            inplace=True
        )

        # Step 3: Prepare input df for merge
        df = df.copy()
        df.rename(
            columns={
                "Material": "Original Material Number",
                "Plant": "Original Plant"
            },
            inplace=True
        )

        # Step 4: Fix merge datatype mismatch
        df["Original Material Number"] = df["Original Material Number"].astype(str)
        mapper_2500["Original Material Number"] = mapper_2500["Original Material Number"].astype(str)

        # Now safe to merge
        df = df.merge(mapper_2500, on="Original Material Number", how="left")

        # Step 5: Create new Material Number column
        df["Material"] = np.where(
            df["New Material Number"].notna(),
            df["New Material Number"],
            df["Original Material Number"]
        )

        # Step 6: Create new Plant column
        df["Plant"] = np.where(
            df["Plant code"].notna(),
            df["Plant code"],
            df["Original Plant"]
        )

        # Step 7: Drop intermediate columns
        df.drop(columns=["New Material Number", "Plant code"], inplace=True)

        return df

    # Apply mapping to all datasets
    df_HC = apply_old_new_material_mapping(df_HC, df_WPMC)
    df_MPD = apply_old_new_material_mapping(df_MPD, df_WPMC)
    df_MI = apply_old_new_material_mapping(df_MI, df_WPMC)

    # Rename columns back to original names
    df_HC.drop(columns=["Material", "Plant"], inplace=True)
    df_MPD.drop(columns=["Material", "Plant"], inplace=True)
    df_MI.drop(columns=["Material", "Plant"], inplace=True)

    df_HC.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MPD.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MI.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)

    logger.info("✅ Material code mapping completed")

except Exception as e:
    fail("Error during material code mapping.", e)

# -------------------------------------------------------------------
# 4) Merge Required Columns
# -------------------------------------------------------------------
try:
    logger.info("🔗 Merging historical consumption with MI and price data")

    # Validate required columns exist before merging
    validate_columns(df_HC, ["Material", "Plant", "Posting_Date", "Quantity", "Movement_Type"], "Historical_Consumption")
    validate_columns(df_MI, ["Material", "Plant", "MRP_Type"], "Material_Information")
    validate_columns(df_MPD, ["Material", "Plant", "Moving_price"], "Material_Price_Data")

    df_base = (
        df_HC.merge(df_MI[["Material", "Plant", "MRP_Type"]], on=["Material", "Plant"], how="left")
             .merge(df_MPD[["Material", "Plant", "Moving_price"]], on=["Material", "Plant"], how="left")
    )

    logger.info(f"Merged base shape: {df_base.shape}")

except KeyError as e:
    fail("Required column missing before merge.", e)
except Exception as e:
    fail("Error during merging base datasets.", e)

# -------------------------------------------------------------------
# 4) Keep latest record per Material-Plant
# -------------------------------------------------------------------
try:
    logger.info("📅 Converting Posting_Date and selecting latest per Material-Plant")
    df_base = df_base.copy()
    # ensure posting date parsed
    if "Posting_Date" in df_base.columns:
        df_base["Posting_Date"] = pd.to_datetime(df_base["Posting_Date"], errors="coerce")
    else:
        logger.warning("Posting_Date column not present; continuing without date-based latest selection.")

    sort_cols = ["Material", "Plant", "Posting_Date"] if "Posting_Date" in df_base.columns else ["Material", "Plant"]
    df_base_latest = (
        df_base.sort_values(sort_cols, ascending=[True, True, False] if "Posting_Date" in df_base.columns else [True, True])
               .drop_duplicates(subset=["Material", "Plant"], keep="first")
               .copy()
    )

    logger.info(f"Latest-per-material shape: {df_base_latest.shape}")
except Exception as e:
    fail("Error while selecting latest records.", e)

# -------------------------------------------------------------------
# 5) Select final columns for Power BI
# -------------------------------------------------------------------
try:
    logger.info("🗂 Selecting final columns for Power BI")

    cols_wanted = ["Plant", "Material", "Material_Type", "MRP_Type",
                   "Movement_Type", "Posting_Date", "Quantity", "Moving_price"]

    # keep only available wanted columns (log if any missing)
    existing = [c for c in cols_wanted if c in df_base_latest.columns]
    missing = [c for c in cols_wanted if c not in df_base_latest.columns]
    if missing:
        logger.warning(f"Some expected columns are missing and will not be in final output: {missing}")

    df_base_final = df_base_latest[existing].drop_duplicates().copy()

    logger.info(f"Final dataframe prepared with shape: {df_base_final.shape}")

except Exception as e:
    fail("Error selecting final columns.", e)

# -------------------------------------------------------------------
# 6) Diagnostics / Summary
# -------------------------------------------------------------------
try:
    logger.info("📊 Diagnostics / Summary")
    logger.info(f"Total final rows: {len(df_base_final)}")
    logger.info(f"Unique plants: {df_base_final['Plant'].nunique() if 'Plant' in df_base_final.columns else 'N/A'}")
    logger.info(f"Sample:\n{df_base_final.head(10).to_string(index=False)}")
except Exception as e:
    logger.warning("Failed to produce diagnostics.", e)

# -------------------------------------------------------------------
# 7) Upload to BigQuery
# -------------------------------------------------------------------
try:
    logger.info("⬆ Uploading to BigQuery")
    project_id = "sgc-dev-mro"
    dataset_id = "PBI_IntermediateLayer_Validation"
    table_id = "StockMovement"
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"Found existing table `{table_id}` — will overwrite.")
    except Exception:
        table_exists = False
        logger.info(f"Table `{table_id}` not found — will create.")

    write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY
    job_config = bigquery.LoadJobConfig(write_disposition=write_mode, autodetect=True)

    job = client.load_table_from_dataframe(df_base_final, table_ref, job_config=job_config)
    job.result()

    log_table_upload(logger, df_base_final, table_id, "upload")

    if table_exists:
        logger.info(f"✅ Table `{table_id}` overwritten successfully in dataset `{dataset_id}`.")
    else:
        logger.info(f"✅ Table `{table_id}` created successfully in dataset `{dataset_id}`.")

except Exception as e:
    fail("Failed to upload final dataframe to BigQuery.", e)

logger.info("🎉 Stock Movement ETL completed successfully.")
