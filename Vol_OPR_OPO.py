# =====================================================================================
# Logging + Debug Safe Script for Vol_OPR_OPO_PR_PO_Validation
# =====================================================================================

import pandas as pd
import numpy as np
from decimal import Decimal
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload
from BQ_Connection_MRO_Validation import *

# -------------------------------------------------------------------------------------
# CENTRALIZED LOGGING SETUP
# -------------------------------------------------------------------------------------
logger = get_logger(__name__)
section(logger, "Volume of PO/PR Materials Started")

# =============================
# 1️⃣ Queries
# =============================
queries = {
    "OPEN_PO": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.OPEN_PO`;',
    "OPEN_PR": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;',
    "MI": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;',
    "PLO": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Planned_Orders`;',
    "MPD": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;',
    "PO": 'SELECT DISTINCT * FROM `sgc-dev-mro.MRO_VALIDATION.POs`;',
    "WO": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Work_Order`;',
    "PR_PO": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.PR_PO_Tracking`;',
    "MCS": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Current_Stock`;',
    "CE": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.currency_exchange`;',
    "WPMC": 'SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;'
}

dfs = {}

# =============================
# 2️⃣ Load DataFrames with Logging
# =============================
for name, query in queries.items():
    try:
        logger.info(f"Loading query for: {name}")
        df = client.query(query).to_dataframe()
        dfs[name] = df
        df_info(logger, df, name)
    except Exception as e:
        logger.error(f"❌ FAILED to load {name}: {str(e)}")
        raise

# Extract frames
df_OPO = dfs["OPEN_PO"]
df_OPR = dfs["OPEN_PR"]
df_MI = dfs["MI"]
df_PLO = dfs["PLO"]
df_MPD = dfs["MPD"]
df_PO = dfs["PO"]
df_WO = dfs["WO"]
df_PR_PO = dfs["PR_PO"]
df_MCS = dfs["MCS"]
df_CE = dfs["CE"]
df_WPMC = dfs["WPMC"]

# =============================
# 3️⃣ Column Cleanup
# =============================
logger.info("Cleaning material columns...")

cols_strip = {
    "df_OPO": "Material",
    "df_OPR": "Material_Number",
    "df_MI": "Material",
    "df_PLO": "Material",
    "df_MPD": "Material",
    "df_WO": "Material",
    "df_PR_PO": "Material_Number",
    "df_MCS": "Material"
}

for df_name, col in cols_strip.items():
    try:
        df = globals()[df_name]
        df[col] = df[col].astype(str).str.lstrip("0")
        logger.info(f"{df_name}: cleaned column {col}")
    except Exception as e:
        logger.error(f"Failed cleaning material column in {df_name}: {str(e)}")

# Remove duplicates
for name in ["df_OPO", "df_OPR", "df_MI", "df_PLO", "df_MPD", "df_WO", "df_PR_PO", "df_MCS", "df_CE"]:
    before = len(globals()[name])
    globals()[name] = globals()[name].drop_duplicates()
    after = len(globals()[name])
    logger.info(f"{name}: removed {before - after} duplicate rows")

# =============================
# 4️⃣ Rename & Filter Columns
# =============================
try:
    df_OPR_sel = df_OPR.rename(columns={
        "Material_Number": "Material",
        "Date_Of_Latest_Update": "PR_Date_Of_Latest_Update",
        "Quantity_Requested": "PR_Quantity_Requested",
        "Order_Quantity": "PR_Order_Quantity"
    })

    df_OPR_sel.drop(columns=["category", "description"], inplace=True, errors="ignore")

    df_sel_MI = df_MI[["Material", "Plant", "MRP_Type", "Material_Status"]]

    df_OPO.drop(columns=["Category", "Description"], inplace=True, errors="ignore")

    df_PR_PO = df_PR_PO.rename(columns={"Material_Number": "Material"})
    df_MPD_sel = df_MPD[["Material", "Plant", "Moving_price"]]

    df_WO_sel = df_WO[["Material", "Plant", "Work_Order_Priority"]]
    
    df_MCS_sel = df_MCS[["Material", "Plant", "Last_Posting_Date"]]
    df_CE_sel = df_CE[df_CE['Exch_Rate_Type'] == 'M']

except Exception as e:
    logger.error("Error during column filtering: " + str(e))
    raise

# =============================
# 5️⃣ Merge Material Current Stock with OPR
# =============================
try:
    df_PL_PR = pd.merge(df_MCS_sel, df_OPR_sel, how="left", on=["Material", "Plant"])
    df_info(logger, df_PL_PR, "df_PL_PR")
except Exception as e:
    logger.error("❌ Merge failed (MCS + OPR): " + str(e))
    raise

# =============================
# 6️⃣ Calculate Open PO Value & Advanced Currency Conversion
# =============================
try:
    # Calculate basic Open PO Value
    df_OPO["Open_PO_Value"] = df_OPO["Delivered_Qty"] * df_OPO["Price"]
    df_OPO["Open_PO_Value_With_Currency"] = (
        df_OPO["Open_PO_Value"].astype(str) + ' ' + df_OPO["Currency"]
    )
    logger.info("💰 Basic Open PO Value calculation complete.")

    # Advanced Currency Conversion using merge_asof
    logger.info("💱 Starting advanced currency conversion...")
    
    # Make safe copies
    df_po = df_OPO.copy()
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

    # Prepare final PO dataframe
    df_sel_PO = df_merged.rename(columns={
        "Scheduled_Qty": "PO_Scheduled_Qty",
        "Delivered_Qty": "PO_Delivered_Qty",
        "Qty_To_Be_Delivered": "PO_Qty_To_Be_Delivered",
        "Date_Of_Latest_Update": "PO_Date_Of_Latest_Update",
        "Currency_x": "Currency"
    })

    df_sel_PO.drop(['Currency_y'], axis=1, inplace=True, errors='ignore')
    
    logger.info(f"💱 Advanced currency conversion completed. Final shape: {df_sel_PO.shape}")

except Exception as e:
    logger.error("❌ Failed PO Value & Currency Conversion: " + str(e))
    raise

# =============================
# 7️⃣ Merge all data
# =============================
try:
    # Merge PL_PR with PO data using outer join
    df_PL_PR_PO = pd.merge(df_PL_PR, df_sel_PO, on=["Material", "Plant"], how="outer")
    
    # Drop unnecessary columns
    df_PL_PR_PO.drop(['Material_Type_x', 'Type_x', 'Type_y', 'Currency_y'], axis=1, inplace=True, errors='ignore')
    
    # Merge with Material Information
    df_Merge = pd.merge(df_PL_PR_PO, df_sel_MI, on=["Material", "Plant"], how="left")
    
    # Remove plant filtering and drop duplicates
    df_Merge_final = df_Merge.drop_duplicates()
    df_Merge_final = df_Merge_final.drop_duplicates()
    
    # Merge with Price Data
    df_Merge_final = pd.merge(df_Merge_final, df_MPD_sel, on=["Material", "Plant"], how="left")

    df_info(logger, df_Merge_final, "df_Merge_final")

except Exception as e:
    logger.error("❌ Final merge failed: " + str(e))
    raise

# =============================
# 8️⃣ PR-PO Value Calculation
# =============================
try:
    df_PR_PO_MPD = pd.merge(df_PR_PO, df_MPD_sel, on=["Material", "Plant"], how="left")
    
    # Create new columns
    df_PR_PO_MPD['PR_Value'] = df_PR_PO_MPD['PR_Quantity'] * df_PR_PO_MPD['Moving_price']
    df_PR_PO_MPD['PO_Value'] = df_PR_PO_MPD['PO_Quantity'] * df_PR_PO_MPD['Moving_price']

    logger.info("💰 PR-PO value calculation completed")

except Exception as e:
    logger.error("❌ Failed PR-PO value calculation: " + str(e))
    raise

# =============================
# 9️⃣ Material Code Integration (Old→New Material Mapping)
# =============================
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
    df_Final = apply_old_new_material_mapping(df_Merge_final, df_WPMC)
    df_PR_PO_Final = apply_old_new_material_mapping(df_PR_PO_MPD, df_WPMC)
    
    # Rename columns back to original names
    df_Final.drop(columns=["Material", "Plant"], inplace=True)
    df_PR_PO_Final.drop(columns=["Material", "Plant"], inplace=True)

    df_Final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_PR_PO_Final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed for both Vol_OPR_OPO and PR_PO dataframes")

except Exception as e:
    logger.error("❌ Error during material code mapping: " + str(e))
    raise

# =============================
# 🔟 Push to BigQuery
# =============================
project_id = "sgc-dev-mro"
dataset_id = "PBI_IntermediateLayer_Validation"

tables_to_push = [
    {"table_id": "Vol_OPR_OPO", "df": df_Final},
    {"table_id": "PR_PO", "df": df_PR_PO_Final}
]

for t in tables_to_push:
    table_id = t["table_id"]
    df = t["df"]
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"Table {table_id} exists: will overwrite.")
    except:
        table_exists = False
        logger.info(f"Table {table_id} does not exist: will create.")

    write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY

    try:
        job_config = bigquery.LoadJobConfig(write_disposition=write_mode, autodetect=True)
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()
        
        log_table_upload(logger, df, table_id, "upload")
        logger.info(f"✅ Successfully loaded {table_id}")

    except Exception as e:
        logger.error(f"❌ FAILED loading table {table_id}: {str(e)}")
        raise

logger.info("🎉 Script completed successfully!")
