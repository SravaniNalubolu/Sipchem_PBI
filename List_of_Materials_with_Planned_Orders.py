#!/usr/bin/env python3
# ==========================================================
# 🧠 Script: List_of_Materials_with_Planned_Orders.py
# 🧾 Purpose: Create dataset and upload to BigQuery with centralized logging
# ==========================================================

import os
import sys
import pandas as pd
import numpy as np
from datetime import datetime
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload
from BQ_Connection_MRO_Validation import *  # imports BigQuery client, etc.

# ==========================================================
# 0️⃣ CENTRALIZED LOGGING SETUP
# ==========================================================
logger = get_logger(__name__)
section(logger, "List of Materials with Planned Orders Started")

# ==========================================================
# 1️⃣ Load Required Tables
# ==========================================================
try:
    logger.info("🔹 Loading data from BigQuery...")

    queries = {
        "PLO": """SELECT Material, Planned_order_Number, Order_Quantity,
                         Planned_order_created_date, Material_Type, Plant
                   FROM `sgc-dev-mro.MRO_VALIDATION.Planned_Orders`;""",
        "MPD": """SELECT Material, Material_type, Plant, Moving_price
                   FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;""",
        "MCS": """SELECT Material, Material_type, Plant, On_Hand_Quantity
                   FROM `sgc-dev-mro.MRO_VALIDATION.Material_Current_Stock`;""",
        "MI2": """SELECT Material, Material_type, Plant, MRP_Type
                   FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;""",
        "OPO": """SELECT Material, Plant, Purchasing_Doc AS PO_Number
                   FROM `sgc-dev-mro.MRO_VALIDATION.OPEN_PO`;""",
        "OPR": """SELECT Material_Number AS Material, Plant, Open_PR AS PR_Number
                   FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;""",
        "WPMC": """SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"""
    }

    df_PLO = client.query(queries["PLO"]).to_dataframe()
    df_MPD = client.query(queries["MPD"]).to_dataframe()
    df_MCS = client.query(queries["MCS"]).to_dataframe()
    df_MI2 = client.query(queries["MI2"]).to_dataframe()
    df_OPO = client.query(queries["OPO"]).to_dataframe()
    df_OPR = client.query(queries["OPR"]).to_dataframe()
    df_WPMC = client.query(queries["WPMC"]).to_dataframe()

    logger.info("✅ All tables loaded successfully.")
    
    df_info(logger, df_PLO, "PLO")
    df_info(logger, df_MPD, "MPD")
    df_info(logger, df_MCS, "MCS")
    df_info(logger, df_MI2, "MI2")
    df_info(logger, df_OPO, "OPO")
    df_info(logger, df_OPR, "OPR")
    df_info(logger, df_WPMC, "WP_Material_Code")

except Exception as e:
    logger.exception("❌ Failed to load tables from BigQuery.")
    sys.exit(1)

# ==========================================================
# 2️⃣ Data Cleaning
# ==========================================================
def clean_df(df, material_col="Material"):
    df = df.copy()
    df[material_col] = df[material_col].astype(str).str.lstrip("0")
    if "Plant" in df.columns:
        df["Plant"] = df["Plant"].astype(str).str.lstrip("0")
        df = df[df["Plant"] == "2500"]
    df = df.drop_duplicates().copy()
    return df

try:
    logger.info("🧹 Cleaning data...")
    df_PLO = clean_df(df_PLO)
    df_MPD = clean_df(df_MPD)
    df_MCS = clean_df(df_MCS)
    df_MI2 = clean_df(df_MI2)
    df_OPO = clean_df(df_OPO)
    df_OPR = clean_df(df_OPR)
    # Skip cleaning for WP_Material_Code as it has different column names
    # df_WPMC has columns: "Material Number", "Old Material Number", not "Material"
    logger.info("✅ Data cleaning completed (skipped WP_Material_Code).")
except Exception as e:
    logger.exception("❌ Error during data cleaning.")
    sys.exit(1)

# ==========================================================
# 3️⃣ Deduplication
# ==========================================================
def dedup_lookup(df, key_cols, name):
    dupes = df[df.duplicated(subset=key_cols, keep=False)]
    if not dupes.empty:
        warn_dupes(logger, dupes, key_cols, name)
    return df.drop_duplicates(subset=key_cols, keep="first").copy()

try:
    logger.info("🔎 Checking for duplicate keys...")
    df_MPD = dedup_lookup(df_MPD, ["Material", "Plant"], "Material_Price_Data")
    df_MCS = dedup_lookup(df_MCS, ["Material", "Plant"], "Material_Current_Stock")
    df_MI2 = dedup_lookup(df_MI2, ["Material", "Plant"], "Material_Information")
    logger.info("✅ Deduplication completed.")
except Exception as e:
    logger.exception("❌ Error during deduplication.")
    sys.exit(1)

# ==========================================================
# 4️⃣ Merge All Data
# ==========================================================
try:
    logger.info("🔗 Merging datasets...")
    df_final = (
        df_PLO
        .merge(df_MPD, on=["Material", "Plant"], how="left")
        .merge(df_MCS, on=["Material", "Plant"], how="left")
        .merge(df_MI2[["Material", "Plant", "MRP_Type"]], on=["Material", "Plant"], how="left")
    )
    logger.info(f"✅ Merge completed. Final shape: {df_final.shape}")
except Exception as e:
    logger.exception("❌ Merge operation failed.")
    sys.exit(1)

# ==========================================================
# 5️⃣ Derive Order Status (PR/PO)
# ==========================================================
try:
    df_final["PO_Flag"] = df_final.set_index(["Material", "Plant"]).index.isin(
        df_OPO.set_index(["Material", "Plant"]).index
    )
    df_final["PR_Flag"] = df_final.set_index(["Material", "Plant"]).index.isin(
        df_OPR.set_index(["Material", "Plant"]).index
    )

    df_final["Order_Status"] = np.select(
        [
            (df_final["PO_Flag"]) & (~df_final["PR_Flag"]),
            (~df_final["PO_Flag"]) & (df_final["PR_Flag"]),
            (df_final["PO_Flag"]) & (df_final["PR_Flag"])
        ],
        ["OPO", "OPR", "Both in OPR and OPO"],
        default="No Order"
    )

    df_final.drop(columns=["PO_Flag", "PR_Flag"], inplace=True)
    logger.info("✅ Order Status derived successfully.")
except Exception as e:
    logger.exception("❌ Error deriving Order Status.")
    sys.exit(1)

# ==========================================================
# 6️⃣ Add PR/PO Numbers
# ==========================================================
try:
    po_numbers = (
        df_OPO.groupby(["Material", "Plant"])["PO_Number"]
        .apply(lambda x: ", ".join(x.dropna().astype(str)))
        .reset_index()
        .rename(columns={"PO_Number": "PO_Numbers"})
    )

    pr_numbers = (
        df_OPR.groupby(["Material", "Plant"])["PR_Number"]
        .apply(lambda x: ", ".join(x.dropna().astype(str)))
        .reset_index()
        .rename(columns={"PR_Number": "PR_Numbers"})
    )

    df_final = (
        df_final
        .merge(po_numbers, on=["Material", "Plant"], how="left")
        .merge(pr_numbers, on=["Material", "Plant"], how="left")
        .fillna({"PO_Numbers": "None", "PR_Numbers": "None"})
    )
    logger.info("✅ Added PR/PO numbers successfully.")
except Exception as e:
    logger.exception("❌ Error adding PR/PO numbers.")
    sys.exit(1)

# ==========================================================
# 7️⃣ Dates, Stock, Order Age, and Value
# ==========================================================
try:
    df_final["Planned_order_created_date"] = pd.to_datetime(
        df_final["Planned_order_created_date"], errors="coerce"
    ).dt.tz_localize(None)

    today = pd.Timestamp.today().normalize().tz_localize(None)
    df_final["Planned_order_created_date_str"] = df_final["Planned_order_created_date"].dt.strftime("%d-%m-%Y")

    df_final["Stock_Status"] = np.where(
        df_final["On_Hand_Quantity"].fillna(0) == 0, "Zero Stock", "In Stock"
    )
    df_final["Order_Age_Days"] = (today - df_final["Planned_order_created_date"]).dt.days
    df_final["Order_Value"] = (
        df_final["Order_Quantity"].fillna(0) * df_final["Moving_price"].fillna(0)
    )

    # Select only the final 16 columns to match Jupyter notebook
    df_final = df_final[[
        "Material",
        "Material_Type",
        "Plant",
        "MRP_Type",
        "Planned_order_Number",
        "Order_Quantity",
        "Moving_price",
        "Order_Value",
        "On_Hand_Quantity",
        "Stock_Status",
        "Planned_order_created_date",
        "Planned_order_created_date_str",
        "Order_Status",
        "Order_Age_Days",
        "PO_Numbers",
        "PR_Numbers"
    ]]

    logger.info(f"📊 Final column selection: {len(df_final.columns)} columns")
    logger.info(f"📊 Final columns: {list(df_final.columns)}")
    logger.info("✅ Date and numeric computations completed.")
except Exception as e:
    logger.exception("❌ Error computing date or numeric fields.")
    sys.exit(1)

# ==========================================================
# 8️⃣ Material Code Integration (Old→New Material Mapping)
# ==========================================================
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

    # Apply mapping to final dataframe
    df_final = apply_old_new_material_mapping(df_final, df_WPMC)
    
    # Rename columns back to original names
    df_final.drop(columns=["Material", "Plant"], inplace=True)
    df_final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed")

except Exception as e:
    logger.exception("❌ Error during material code mapping")
    sys.exit(1)

# ==========================================================
# 8️⃣ Upload to BigQuery
# ==========================================================
try:
    project_id = "sgc-dev-mro"
    dataset_id = "PBI_IntermediateLayer_Validation"
    table_id = "List_of_Materials_with_Planned_Orders"
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"✅ Table `{table_id}` exists — will be overwritten.")
    except Exception:
        table_exists = False
        logger.info(f"ℹ️ Table `{table_id}` does not exist — will be created.")

    write_mode = (
        bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists
        else bigquery.WriteDisposition.WRITE_EMPTY
    )

    job_config = bigquery.LoadJobConfig(write_disposition=write_mode, autodetect=True)
    job = client.load_table_from_dataframe(df_final, table_ref, job_config=job_config)
    job.result()

    log_table_upload(logger, df_final, table_id, "upload")

    if table_exists:
        logger.info(f"✅ Table `{table_id}` overwritten successfully.")
    else:
        logger.info(f"✅ Table `{table_id}` created successfully.")
except Exception as e:
    logger.exception("❌ Failed to upload data to BigQuery.")
    sys.exit(1)

# ==========================================================
# ✅ Wrap-up
# ==========================================================
logger.info("🎉 Script completed successfully!")
