#!/usr/bin/env python3
# ========================================================================
# Script: Material_Below_ROP_Status_Load.py
# Purpose: Create & upload Material Below ROP Status with centralized logging
# ========================================================================

import os
import sys
import pandas as pd
import numpy as np
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload

from BQ_Connection_MRO_Validation import *   # loads BigQuery client

# ========================================================================
# 0️⃣ CENTRALIZED LOGGING SETUP
# ========================================================================
logger = get_logger(__name__)
section(logger, "Material Below ROP Status Load Started")

# ========================================================================
# 1️⃣ DEFINE QUERIES
# ========================================================================
try:
    logger.info("📌 Preparing SQL queries...")

    q_MCS  = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Current_Stock`;"
    q_MCSL = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Stock_Limits`;"
    q_OPO  = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.OPEN_PO`;"
    q_OPR  = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;"
    q_MI   = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;"
    q_PLO  = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Planned_Orders`;"
    q_MPD  = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;"
    q_WPMC = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"

    logger.info("✅ SQL queries ready.")

except Exception:
    logger.exception("❌ Failed while defining SQL queries.")
    sys.exit(1)

# ========================================================================
# 2️⃣ LOAD DATA WITH GRACEFUL ERROR HANDLING
# ========================================================================
try:
    logger.info("📥 Loading data from BigQuery...")

    df_MCS  = client.query(q_MCS ).to_dataframe()
    df_OPO  = client.query(q_OPO ).to_dataframe()
    df_OPR  = client.query(q_OPR ).to_dataframe()
    df_MI   = client.query(q_MI  ).to_dataframe()
    df_PLO  = client.query(q_PLO ).to_dataframe()
    df_MPD  = client.query(q_MPD ).to_dataframe()
    df_WPMC = client.query(q_WPMC).to_dataframe()

    # Handle missing Material_Stock_Limits table gracefully
    try:
        df_MCSL = client.query(q_MCSL).to_dataframe()
        logger.info("✅ Material_Stock_Limits table loaded successfully.")
    except Exception as e:
        logger.warning(f"⚠️ Material_Stock_Limits table not found, creating empty DataFrame: {e}")
        df_MCSL = pd.DataFrame(columns=["Material", "Plant", "Reorder_Point", "Max_Stock_Level", "Posting_Date"])

    logger.info("✅ All tables loaded successfully.")

    df_info(logger, df_MCS, "MCS")
    df_info(logger, df_MCSL, "MCSL")
    df_info(logger, df_OPO, "OPO")
    df_info(logger, df_OPR, "OPR")
    df_info(logger, df_MI, "MI")
    df_info(logger, df_PLO, "PLO")
    df_info(logger, df_MPD, "MPD")

except Exception:
    logger.exception("❌ Failed to load data from BigQuery.")
    sys.exit(1)

# ========================================================================
# 3️⃣ CLEANING
# ========================================================================
try:
    logger.info("🧹 Cleaning and preparing data...")

    # Strip leading zeros safely
    def strip(df, col):
        df[col] = df[col].astype(str).str.lstrip("0")
        return df

    strip(df_MCS, "Material")
    strip(df_MCSL, "Material")
    strip(df_OPO, "Material")
    strip(df_OPR, "Material_Number")
    strip(df_MI, "Material")
    strip(df_PLO, "Material")
    strip(df_MPD, "Material")

    # Convert Posting_Date
    df_MCSL["Posting_Date"] = pd.to_datetime(
        df_MCSL["Posting_Date"], format="%Y%m%d", errors="coerce"
    ).dt.strftime("%d-%m-%Y")

    logger.info("🧼 Removing duplicates and sorting...")

    df_MCS_dd  = df_MCS.drop_duplicates()
    df_MCSL_dd = df_MCSL.drop_duplicates()

    df_MCS_sort  = df_MCS_dd.sort_values("Last_Posting_Date", ascending=False)
    df_MCSL_sort = df_MCSL_dd.sort_values("Posting_Date", ascending=False)

    df_MCS_la  = df_MCS_sort.drop_duplicates(subset=["Material", "Plant"], keep="first")
    df_MCSL_l  = df_MCSL_sort.drop_duplicates(subset=["Material", "Plant"], keep="first")

    logger.info("✅ Cleaning complete.")

except Exception:
    logger.exception("❌ Error during data cleaning.")
    sys.exit(1)

# ========================================================================
# 4️⃣ COMPUTE ROP & STOCK STATUS
# ========================================================================
try:
    logger.info("📊 Computing ROP + Stock Status...")

    df_ROP_Status = pd.merge(df_MCS_la, df_MCSL_l, on=["Material", "Plant"], how="left")

    df_final = df_ROP_Status.drop(columns=["Changed_On"], errors="ignore").copy()

    # ROP Status
    df_final["ROP_Status"] = np.where(
        df_final["Reorder_Point"] > df_final["On_Hand_Quantity"],
        "Below ROP",
        "Above ROP",
    )

    df_Below_ROP = df_final[df_final["ROP_Status"] == "Below ROP"].copy()

    # Stock flags
    df_Below_ROP["Stock_Status"] = np.where(
        df_Below_ROP["On_Hand_Quantity"] == 0,
        "Zero Stock",
        "In Stock",
    )

    # PO/PR flags
    df_Below_ROP["PO_Flag"] = df_Below_ROP.set_index(["Material", "Plant"]).index.isin(
        df_OPO.set_index(["Material", "Plant"]).index
    )
    
    # Fix: Rename Material_Number to Material in df_OPR for proper matching
    df_OPR_renamed = df_OPR.rename(columns={"Material_Number": "Material"})
    df_Below_ROP["PR_Flag"] = df_Below_ROP.set_index(["Material", "Plant"]).index.isin(
        df_OPR_renamed.set_index(["Material", "Plant"]).index
    )

    df_Below_ROP["Order_Status"] = np.select(
        [
            df_Below_ROP["PO_Flag"] & ~df_Below_ROP["PR_Flag"],
            ~df_Below_ROP["PO_Flag"] & df_Below_ROP["PR_Flag"],
            df_Below_ROP["PO_Flag"] & df_Below_ROP["PR_Flag"],
        ],
        ["OPO", "OPR", "Both in OPR and OPO"],
        default="No Order",
    )

    df_Below_ROP.drop(columns=["PO_Flag", "PR_Flag"], inplace=True)

    logger.info("✅ ROP computation completed.")

except Exception:
    logger.exception("❌ ROP computation failed.")
    sys.exit(1)

# ========================================================================
# 5️⃣ MERGE WITH PRICE DATA
# ========================================================================
try:
    logger.info("💲 Merging with price data...")

    df_PD = df_MPD.drop_duplicates()[["Material", "Plant", "Moving_price"]]

    df_Merge_final = pd.merge(df_Below_ROP, df_PD, on=["Material", "Plant"], how="left")

    df_Merge_final["Material_Value"] = (
        df_Merge_final["On_Hand_Quantity"] * df_Merge_final["Moving_price"]
    )

    df_Merge_final["Overstock_Quantity"] = np.where(
        df_Merge_final["On_Hand_Quantity"] > df_Merge_final["Max_Stock_Level"],
        df_Merge_final["On_Hand_Quantity"] - df_Merge_final["Max_Stock_Level"],
        0,
    )

    df_Merge_final["Breach_Status"] = np.where(
        df_Merge_final["On_Hand_Quantity"] > df_Merge_final["Max_Stock_Level"],
        "Breached",
        "Not Breached",
    )

    logger.info("✅ Price and overstock calculations complete.")

except Exception:
    logger.exception("❌ Error merging price data.")
    sys.exit(1)

# ========================================================================
# 6️⃣ MERGE WITH MI & PLANNED ORDERS
# ========================================================================
try:
    logger.info("🔗 Merging with Material Info & Planned Orders...")

    df_sel_MI = df_MI.drop_duplicates()[["Material", "Plant", "MRP_Type", "Material_Status"]]
    df_Merge_final = df_Merge_final.merge(df_sel_MI, on=["Material", "Plant"], how="left")

    df_PLO_sel = df_PLO.drop_duplicates()[["Material", "Plant", "MRP_Controller_Type"]]
    df_Merge_final = df_Merge_final.merge(df_PLO_sel, on=["Material", "Plant"], how="left")

    df_Merge_final = df_Merge_final[df_Merge_final["Plant"] == 2500].copy()

    logger.info(f"✅ Final merged dataset shape: {df_Merge_final.shape}")

except Exception:
    logger.exception("❌ Error merging MI or PLO data.")
    sys.exit(1)

# ========================================================================
# 7️⃣ MATERIAL CODE INTEGRATION (OLD→NEW MATERIAL MAPPING)
# ========================================================================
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

    # Apply mapping to the final dataframe
    df_Final = apply_old_new_material_mapping(df_Merge_final, df_WPMC)
    
    # Rename columns back to original names
    df_Final.drop(columns=["Material", "Plant"], inplace=True)
    df_Final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    # Sort and deduplicate
    df_Final = df_Final.sort_values("Last_Posting_Date", ascending=False)
    df_Final = df_Final.drop_duplicates(subset=["Material", "Plant"], keep="first")
    
    logger.info("✅ Material code mapping completed for final dataframe")

except Exception as e:
    logger.exception("❌ Error during material code mapping.")
    sys.exit(1)

# ========================================================================
# 8️⃣ UPLOAD TO BIGQUERY
# ========================================================================
try:
    logger.info("📤 Uploading final dataset to BigQuery...")

    project_id = "sgc-dev-mro"
    dataset_id = "PBI_IntermediateLayer_Validation"
    table_id = "Material_Below_ROP_Status"
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"📌 Table `{table_id}` exists — will be overwritten.")
    except Exception:
        table_exists = False
        logger.info(f"📌 Table `{table_id}` does not exist — will be created.")

    write_mode = (
        bigquery.WriteDisposition.WRITE_TRUNCATE
        if table_exists else bigquery.WriteDisposition.WRITE_EMPTY
    )

    job_config = bigquery.LoadJobConfig(
        write_disposition=write_mode,
        autodetect=True,
    )

    job = client.load_table_from_dataframe(df_Final, table_ref, job_config=job_config)
    job.result()

    log_table_upload(logger, df_Final, table_id, "upload")
    
    if table_exists:
        logger.info(f"✅ Table `{table_id}` overwritten successfully.")
    else:
        logger.info(f"✅ Table `{table_id}` created successfully.")

except Exception:
    logger.exception("❌ Failed to upload dataset to BigQuery.")
    sys.exit(1)

# ========================================================================
# 🎉 DONE
# ========================================================================
logger.info("🎉 Script completed successfully!")
