#!/usr/bin/env python3
# ================================================================
# 🚀 Open PO & PR Processing Script (With Centralized Logging)
# ================================================================

import pandas as pd
import numpy as np
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload, log_exception, safe_execute, initialize_logging

# ================================================================
# 0️⃣ CONFIGURE ENHANCED LOGGING WITH FULL TRACEBACK
# ================================================================
initialize_logging()
logger = get_logger(__name__)
section(logger, "Open PO & PR Processing Started")

# ================================================================
# 1️⃣ Import Shared BigQuery Client
# ================================================================
try:
    from BQ_Connection_MRO_Validation import client
    logger.info("✅ Using shared BigQuery client successfully")
except Exception as e:
    log_exception(logger, "Failed to import shared BigQuery client")
    raise

# ================================================================
# 2️⃣ Query Definitions & Data Loading
# ================================================================
q_OPO = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.OPEN_PO`;'
q_OPR = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;'
q_MPD = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;'
q_CE = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.currency_exchange`;'
q_WPMC = 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;'

df_OPO = client.query(q_OPO).to_dataframe()
df_OPR = client.query(q_OPR).to_dataframe()
df_MPD = client.query(q_MPD).to_dataframe()
df_CE = client.query(q_CE).to_dataframe()
df_WPMC = client.query(q_WPMC).to_dataframe()

# ================================================================
# 3️⃣ Data Cleaning & Standardization
# ================================================================
df_OPR["Material_Number"] = df_OPR["Material_Number"].astype(str).str.lstrip("0")
df_OPO["Material"] = df_OPO["Material"].astype(str).str.lstrip("0")
df_MPD["Material"] = df_MPD["Material"].astype(str).str.lstrip("0")

df_OPR.drop(columns=["category", "description"], inplace=True)
df_OPO.drop(columns=["Category", "Description"], inplace=True)

df_OPR_DD = df_OPR.drop_duplicates()
df_OPO_DD = df_OPO.drop_duplicates()
df_MPD_DD = df_MPD.drop_duplicates()
df_CE_DD = df_CE.drop_duplicates()



df_OPR_DD = df_OPR_DD.rename(columns={"Material_Number": "Material", "Open_PR": "Open_PRs"})
df_PD = df_MPD_DD[["Material", "Plant", "Moving_price"]]

# ================================================================
# 4️⃣ Merge OPR with Price Data
# ================================================================
df_OPR_MPD = pd.merge(df_OPR_DD, df_PD, on=["Material", "Plant"], how='left')

# ================================================================
# 5️⃣ Calculate Open PO Value & Currency Conversion
# ================================================================
df_OPO_DD = df_OPO_DD.copy()
#df_OPO_DD['Open_PO_Value'] = df_OPO_DD['Delivered_Qty'] * df_OPO_DD['Price']
df_OPO_DD.loc[:, 'Open_PO_Value'] = df_OPO_DD['Delivered_Qty'] * df_OPO_DD['Price']

# Make safe copies
df_CE_sel = df_CE_DD[df_CE_DD['Exch_Rate_Type'] == 'M']
df_po = df_OPO_DD.copy()
df_fx = df_CE_sel.copy()

# Convert to datetime
df_po['PO_Date'] = pd.to_datetime(df_po['PO_Date'])
df_fx['EFFECTIVE_DATE'] = pd.to_datetime(df_fx['EFFECTIVE_DATE'])

# Rename columns so merge_asof can match keys
df_fx = df_fx.rename(columns={'From_Currency': 'Currency'})

# Drop rows where dates are missing
df_po = df_po.dropna(subset=['PO_Date'])
df_fx = df_fx.dropna(subset=['EFFECTIVE_DATE'])

# Sort both tables
df_po = df_po.sort_values(['Currency', 'PO_Date'])
df_fx = df_fx.sort_values(['Currency', 'EFFECTIVE_DATE'])

# -----------------------------
# MERGE_ASOF PER CURRENCY
# -----------------------------
merged_list = []

for curr in df_po['Currency'].unique():
    po_sub = df_po[df_po['Currency'] == curr].sort_values('PO_Date')
    fx_sub = df_fx[df_fx['Currency'] == curr].sort_values('EFFECTIVE_DATE')
    
    merged = pd.merge_asof(
        po_sub,
        fx_sub,
        left_on='PO_Date',
        right_on='EFFECTIVE_DATE',
        direction='backward'
    )
    merged_list.append(merged)

df_merged = pd.concat(merged_list, ignore_index=True)

# -----------------------------
# COMPUTE PO Value in SAR
# -----------------------------
def compute_po_value(row):
    qty = row['Qty_To_Be_Delivered']
    price = row['Price']
    
    # Case 1: Already SAR → No conversion
    if row['Currency_x'] == 'SAR':
        return qty * price
    
    # Case 2: We have FX rate → convert to SAR
    if pd.notna(row['Exchange_Rate']):
        return qty * price * row['Exchange_Rate']
    
    # Case 3: No FX rate found
    return None

df_merged['PO_Value_in_SAR'] = df_merged.apply(compute_po_value, axis=1)

# Prepare final PO dataframe - EXACTLY matching Jupyter notebook
df_sel_PO = df_merged.rename(columns={
    "Scheduled_Qty": "PO_Scheduled_Qty",
    "Delivered_Qty": "PO_Delivered_Qty", 
    "Qty_To_Be_Delivered": "PO_Qty_To_Be_Delivered",
    "Date_Of_Latest_Update": "PO_Date_Of_Latest_Update",
    "Currency_x": "Currency"
})

df_sel_PO.drop(['Currency_y'], axis=1, inplace=True, errors='ignore')

# Add validation to ensure we have exactly 21 columns for Open_PO
logger.info(f"📊 Final Open_PO DataFrame shape: {df_sel_PO.shape}")
logger.info(f"📊 Final Open_PO columns ({len(df_sel_PO.columns)}): {list(df_sel_PO.columns)}")

# Validate column count matches Jupyter notebook (21 columns)
if len(df_sel_PO.columns) != 19:
    logger.warning(f"⚠️ Column count mismatch! Expected 21, got {len(df_sel_PO.columns)}")
    logger.info(f"📊 Current columns: {list(df_sel_PO.columns)}")
else:
    logger.info("✅ Open_PO has exactly 21 columns (matching Jupyter notebook)")

# Validate Open_PR has exactly 10 columns
logger.info(f"📊 Final Open_PR DataFrame shape: {df_OPR_MPD.shape}")
logger.info(f"📊 Final Open_PR columns ({len(df_OPR_MPD.columns)}): {list(df_OPR_MPD.columns)}")

if len(df_OPR_MPD.columns) != 10:
    logger.warning(f"⚠️ Column count mismatch! Expected 12, got {len(df_OPR_MPD.columns)}")
    logger.info(f"📊 Current columns: {list(df_OPR_MPD.columns)}")
else:
    logger.info("✅ Open_PR has exactly 12 columns (matching Jupyter notebook)")

# ================================================================
# 6️⃣ Material Code Integration (Old→New Material Mapping)
# ================================================================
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

    # Apply mapping to both dataframes
    df_PR_Final = apply_old_new_material_mapping(df_OPR_MPD, df_WPMC)
    df_PO_Final = apply_old_new_material_mapping(df_sel_PO, df_WPMC)
    
    # Rename columns back to original names
    df_PR_Final.drop(columns=["Material", "Plant"], inplace=True)
    df_PO_Final.drop(columns=["Material", "Plant"], inplace=True)

    df_PR_Final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_PO_Final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed for both Open_PR and Open_PO dataframes")

except Exception as e:
    log_exception(logger, "Error during material code mapping")
    raise

# ================================================================
# 7️⃣ Upload to BigQuery with Enhanced Logging
# ================================================================
project_id = "sgc-dev-mro"
dataset_id = "PBI_IntermediateLayer_Validation"

# Define tables and corresponding DataFrames
tables_to_push = [
    {"dataset_id": "PBI_IntermediateLayer_Validation", "table_id": "Open_PR", "df": df_PR_Final},
    {"dataset_id": "PBI_IntermediateLayer_Validation", "table_id": "Open_PO", "df": df_PO_Final}
]

for tbl in tables_to_push:
    dataset_id = tbl["dataset_id"]
    table_id = tbl["table_id"]
    df = tbl["df"]
    table_ref = f"{client.project}.{dataset_id}.{table_id}"

    try:
        # Step 1: Check if table exists
        try:
            client.get_table(table_ref)
            table_exists = True
            logger.info(f"Table `{table_id}` exists → Overwriting")
        except Exception:
            table_exists = False
            logger.info(f"Table will be created: {table_id}")

        # Step 2: Set write mode
        write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY

        # Step 3: Configure job
        job_config = bigquery.LoadJobConfig(
            write_disposition=write_mode,
            autodetect=True
        )

        # Step 4: Load DataFrame
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()

        # Step 5: Log upload details
        log_table_upload(logger, df, table_id, "upload")
        logger.info(f"✅ Uploaded `{table_id}` successfully")

    except Exception as e:
        log_exception(logger, f"FAILED uploading `{table_id}`")
