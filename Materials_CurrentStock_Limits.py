# ==========================================================
# Imports & Logging Setup - Using centralized logging from shell script
# ==========================================================
from google.cloud import bigquery
import pandas as pd
import numpy as np
from datetime import datetime
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload

# ==========================================================
# Configure Centralized Logging
# ==========================================================
logger = get_logger(__name__)
section(logger, "Material Current Stock Status ETL Started")

# ==========================================================
# Step 1: Use Shared BigQuery Client
# ==========================================================
try:
    # Use the shared client from BQ_Connection_MRO_Validation
    from BQ_Connection_MRO_Validation import client
    logger.info("✅ Using shared BigQuery client successfully")
except Exception as e:
    logger.error(f"❌ Failed to use shared BigQuery client: {e}")
    raise

# ==========================================================
# Step 2: Define SQL Queries
# ==========================================================
queries = {
    "MCS": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Current_Stock`;",
    "MCSL": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Stock_Limits`;",
    "OPO": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.OPEN_PO`;",
    "OPR": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;",
    "MI":  "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;",
    "PLO": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Planned_Orders`;",
    "MPD": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;",
    "WPMC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"
}

dfs = {}

# ==========================================================
# Step 3: Query BigQuery Tables with Graceful Error Handling
# ==========================================================
for key, query in queries.items():
    try:
        logger.info(f"⏳ Loading table: {key}")
        dfs[key] = client.query(query).to_dataframe()
        df_info(logger, dfs[key], key)
    except Exception as e:
        if key == "MCSL":
            # Handle missing Material_Current_Stock_Limits table gracefully
            logger.warning(f"⚠️ Table {key} not found, creating empty DataFrame")
            dfs[key] = pd.DataFrame()
        else:
            logger.error(f"❌ Failed to load {key}: {e}")
            raise

df_MCS = dfs["MCS"]
df_MCSL = dfs["MCSL"]
df_OPO = dfs["OPO"]
df_OPR = dfs["OPR"]
df_MI = dfs["MI"]
df_PLO = dfs["PLO"]
df_MPD = dfs["MPD"]
df_WPMC = dfs["WPMC"]

# Check if MCSL is empty and handle accordingly
if df_MCSL.empty:
    logger.warning("⚠️ Material_Current_Stock_Limits table is empty or missing")
    # Create minimal required columns for MCSL to avoid merge errors
    df_MCSL = pd.DataFrame(columns=["Material", "Plant", "Reorder_Point", "Max_Stock_Level", "Posting_Date"])

# ==========================================================
# Step 4: Normalize Keys
# ==========================================================
try:
    logger.info("🔧 Normalizing material keys...")

    df_MCS["Material"] = df_MCS["Material"].astype(str).str.lstrip("0")
    df_MCSL["Material"] = df_MCSL["Material"].astype(str).str.lstrip("0")
    df_OPO["Material"] = df_OPO["Material"].astype(str).str.lstrip("0")
    df_OPR["Material_Number"] = df_OPR["Material_Number"].astype(str).str.lstrip("0")
    df_MI["Material"] = df_MI["Material"].astype(str).str.lstrip("0")
    df_PLO["Material"] = df_PLO["Material"].astype(str).str.lstrip("0")
    df_MPD["Material"] = df_MPD["Material"].astype(str).str.lstrip("0")

    df_MCSL["Posting_Date"] = pd.to_datetime(
        df_MCSL["Posting_Date"], format="%Y%m%d", errors="coerce"
    ).dt.strftime("%d-%m-%Y")

    logger.info("   ✔ Normalization complete")
except Exception as e:
    logger.error(f"❌ Error during normalization: {e}")
    raise


# ==========================================================
# Step 5: Drop Duplicates
# ==========================================================
logger.info("🧹 Removing duplicates...")
try:
    df_OPO = df_OPO.drop_duplicates()
    df_MCS = df_MCS.drop_duplicates()
    df_MCSL = df_MCSL.drop_duplicates()
    df_OPR = df_OPR.drop_duplicates()
    df_MI = df_MI.drop_duplicates()
    df_PLO = df_PLO.drop_duplicates()
    df_MPD = df_MPD.drop_duplicates()
    logger.info("   ✔ Duplicates removed")
except Exception as e:
    logger.error(f"❌ Error dropping duplicates: {e}")
    raise

# ==========================================================
# Step 6: Select Relevant Columns
# ==========================================================
try:
    df_MI_Filter = df_MI[["Material", "Plant", "MRP_Type", "Material_Status"]]
    df_PLO_Filter = df_PLO[["Material", "Plant", "MRP_Controller_Type"]]
    df_MPD_Filter = df_MPD[["Material", "Plant", "Moving_price"]]
except KeyError as e:
    logger.error(f"❌ Missing column during filtering: {e}")
    raise

# ==========================================================
# Step 7: Merge Current Stock + Stock Limits
# ==========================================================
logger.info("🔗 Merging Current Stock + Limits")
try:
    df_MC_Merge = pd.merge(df_MCS, df_MCSL, on=["Material", "Plant"], how="left")
    df_latest = df_MC_Merge.sort_values("Posting_Date", ascending=False)
    df_final = df_latest.drop(columns=["Changed_On"], errors="ignore")
    # Drop duplicates → keep only the latest record per Material
    df_latest_date = df_final.drop_duplicates(subset=["Material"], keep="first")
    logger.info(f"✔ Latest records selected: {df_latest_date.shape}")
except Exception as e:
    logger.error(f"❌ Merge error: {e}")
    raise

# ==========================================================
# Step 8: Merge with Material Info & Planned Orders
# ==========================================================
logger.info("🔗 Merging with MI and PLO")
try:
    df_MC_MI = pd.merge(df_latest_date, df_MI_Filter, on=["Material", "Plant"], how="left")
    df_MC_MI_PLO = pd.merge(df_MC_MI, df_PLO_Filter, on=["Material", "Plant"], how="left")
except Exception as e:
    logger.error(f"❌ Error merging MI/PLO: {e}")
    raise

# ==========================================================
# Step 9–11: Flags, Status & Breach Logic
# ==========================================================
logger.info("📊 Calculating Stock Flags & Breach Status")
try:
    df_MC_MI_PLO["ROP_Status"] = np.where(
        df_MC_MI_PLO["Reorder_Point"] > df_MC_MI_PLO["On_Hand_Quantity"],
        "Below ROP",
        "Above ROP"
    )

    df_MC_MI_PLO["Stock_Status"] = np.where(
        df_MC_MI_PLO["On_Hand_Quantity"] == 0, "Zero Stock", "In Stock"
    )

    df_MC_MI_PLO["PO_Flag"] = df_MC_MI_PLO.set_index(["Material", "Plant"]).index.isin(
        df_OPO.set_index(["Material", "Plant"]).index
    )

    df_MC_MI_PLO["PR_Flag"] = df_MC_MI_PLO.set_index(["Material", "Plant"]).index.isin(
        df_OPR.set_index(["Material_Number", "Plant"]).index
    )

    df_MC_MI_PLO["Order_Status"] = np.select(
        [
            df_MC_MI_PLO["PO_Flag"] & df_MC_MI_PLO["PR_Flag"],
            df_MC_MI_PLO["PO_Flag"] & ~df_MC_MI_PLO["PR_Flag"],
            ~df_MC_MI_PLO["PO_Flag"] & df_MC_MI_PLO["PR_Flag"],
        ],
        ["Both PO PR", "PO", "PR"],
        default="No Order"
    )

    df_MC_MI_PLO["OverStock_Status"] = np.where(
        df_MC_MI_PLO["On_Hand_Quantity"] > df_MC_MI_PLO["Max_Stock_Level"],
        "Over Stock",
        "WithIn Stock"
    )

    df_MC_MI_PLO["Overstock_Quantity"] = np.where(
        df_MC_MI_PLO["On_Hand_Quantity"] > df_MC_MI_PLO["Max_Stock_Level"],
        df_MC_MI_PLO["On_Hand_Quantity"] - df_MC_MI_PLO["Max_Stock_Level"],
        0
    )

    df_MC_MI_PLO = df_MC_MI_PLO.drop(columns=["PO_Flag", "PR_Flag"])
except Exception as e:
    logger.error(f"❌ Error calculating flags/status: {e}")
    raise

# ==========================================================
# Step 12: Merge Price Data
# ==========================================================
logger.info("💰 Merging Material Price Data")
try:
    df_final = pd.merge(df_MC_MI_PLO, df_MPD_Filter, on=["Material", "Plant"], how="left")
    df_final = df_final.drop_duplicates()
    
    # Select only the required 20 columns
    df_final = df_final[[
        'Material', 'Material_Type', 'On_Hand_Quantity', 'Plant',
        'Last_Posting_Date', 'Reorder_Point', 'Max_Stock_Level',
        'Movement_Type', 'Posting_Date', 'Purchasing_Doc', 'Lead_Time',
        'MRP_Type', 'Material_Status', 'MRP_Controller_Type', 'ROP_Status',
        'Stock_Status', 'Order_Status', 'OverStock_Status', 'Overstock_Quantity',
        'Moving_price'
    ]]
    
    logger.info(f"📊 Final column selection: {len(df_final.columns)} columns")
    logger.info(f"📊 Final columns: {list(df_final.columns)}")
    logger.info(f"✔ Final DF Shape: {df_final.shape}")
except Exception as e:
    logger.error(f"❌ Error merging price data: {e}")
    raise

# ==========================================================
# Step 12.5: Material Code Integration (Old→New Material Mapping)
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

    # Apply mapping to the final dataframe
    df_final = apply_old_new_material_mapping(df_final, df_WPMC)
    
    # Rename columns back to original names
    df_final.drop(columns=["Material", "Plant"], inplace=True)
    df_final.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    # Sort and deduplicate
    df_final = df_final.sort_values("Last_Posting_Date", ascending=False)
    df_final = df_final.drop_duplicates(subset=["Material", "Plant"], keep="first")
    
    logger.info("✅ Material code mapping completed for final dataframe")

except Exception as e:
    logger.error(f"❌ Error during material code mapping: {e}")
    raise

# ==========================================================
# Step 13: Upload to BigQuery
# ==========================================================
project_id = "sgc-dev-mro"
dataset_id = "PBI_IntermediateLayer_Validation"
table_id = "Materials_Current_Stock_Status"
table_ref = f"{project_id}.{dataset_id}.{table_id}"

logger.info("⬆ Uploading DataFrame to BigQuery...")

try:
    client.get_table(table_ref)
    table_exists = True
    logger.info("✔ Table exists. Will overwrite.")
except Exception:
    table_exists = False
    logger.info("ℹ Table does not exist. Will create.")

write_mode = (
    bigquery.WriteDisposition.WRITE_TRUNCATE
    if table_exists
    else bigquery.WriteDisposition.WRITE_EMPTY
)

job_config = bigquery.LoadJobConfig(write_disposition=write_mode, autodetect=True)

try:
    job = client.load_table_from_dataframe(df_final, table_ref, job_config=job_config)
    job.result()
    log_table_upload(logger, df_final, table_id, "upload")
    logger.info("🎉 Upload Completed Successfully!")
except Exception as e:
    logger.error(f"❌ Failed to upload BigQuery table: {e}")
    raise

logger.info("🏁 Script completed successfully!\n")
