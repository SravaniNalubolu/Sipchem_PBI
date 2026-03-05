# ==========================================================
# Imports & Logging Setup - Using centralized logging from shell script
# ==========================================================
import pandas as pd
from datetime import datetime
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload

# ==========================================================
# Configure Centralized Logging
# ==========================================================
logger = get_logger(__name__)
section(logger, "Material Categories ETL Started")

# ==========================================================
# Step 1: Import Shared BigQuery Client
# ==========================================================
try:
    from BQ_Connection_MRO_Validation import client
    logger.info("✅ Using shared BigQuery client successfully")
except Exception as e:
    logger.error(f"❌ Failed to import shared BigQuery client: {e}")
    raise

# ==========================================================
# Step 2: Load Data from BigQuery
# ==========================================================
queries = {
    "HC":  "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Historical_Consumption`;",
    "EQC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Equipment_Criticality`;",
    "MI":  "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;",
    "MPD": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;",
    "MCS": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Current_Stock`;",
    "WPMC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"
}

dfs = {}

for name, query in queries.items():
    try:
        logger.info(f"⏳ Loading table: {name}")
        dfs[name] = client.query(query).to_dataframe()
        df_info(logger, dfs[name], name)
    except Exception as e:
        logger.error(f"❌ Error loading table {name}: {e}")
        raise

df_HC  = dfs["HC"]
df_EQC = dfs["EQC"]
df_MI  = dfs["MI"]
df_MPD = dfs["MPD"]
df_MCS = dfs["MCS"]
df_WPMC = dfs["WPMC"]

# ==========================================================
# Step 3: Material Code Integration (Old→New Material Mapping)
# ==========================================================
try:
    logger.info("🔄 Applying old→new material mapping from WP_Material_Code")
    
    import numpy as np
    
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
    df_EQC = apply_old_new_material_mapping(df_EQC, df_WPMC)
    df_MI = apply_old_new_material_mapping(df_MI, df_WPMC)
    df_MPD = apply_old_new_material_mapping(df_MPD, df_WPMC)
    df_MCS = apply_old_new_material_mapping(df_MCS, df_WPMC)

    # Rename columns back to original names
    df_HC.drop(columns=["Material", "Plant"], inplace=True)
    df_EQC.drop(columns=["Material", "Plant"], inplace=True)
    df_MI.drop(columns=["Material", "Plant"], inplace=True)
    df_MPD.drop(columns=["Material", "Plant"], inplace=True)
    df_MCS.drop(columns=["Material", "Plant"], inplace=True)

    df_HC.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_EQC.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MI.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MPD.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MCS.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)

    logger.info("✅ Material code mapping completed")

except Exception as e:
    logger.error(f"❌ Error during material code mapping: {e}")
    raise

# ==========================================================
# Step 4: Clean & Deduplicate
# ==========================================================
try:
    logger.info("🔧 Normalizing Material fields...")
    for df in [df_HC, df_EQC, df_MI, df_MPD, df_MCS]:
        df["Material"] = df["Material"].astype(str).str.lstrip("0")

    df_HC_dd  = df_HC.drop_duplicates()
    df_EQC_dd = df_EQC.drop_duplicates()
    df_MI_dd  = df_MI.drop_duplicates()
    df_MPD_dd = df_MPD.drop_duplicates()
    df_MCS_dd = df_MCS.drop_duplicates()

    logger.info("   ✔ Deduplication complete")

except Exception as e:
    logger.error(f"❌ Error in data cleaning: {e}")
    raise

# ==========================================================
# Step 4: Keep Only Latest Posting from Current Stock
# ==========================================================
try:
    df_MCS_la = (
        df_MCS_dd.sort_values("Last_Posting_Date", ascending=False)
                  .drop_duplicates(subset=["Material", "Plant"], keep="first")
    )
    logger.info(f"✔ Latest stock selection completed: {df_MCS_la.shape}")

except Exception as e:
    logger.error(f"❌ Failed to compute latest posting per material: {e}")
    raise

# ==========================================================
# Step 5: Consumption Classification Function
# ==========================================================
def classify_consumption_on_replenishable(
    result_df: pd.DataFrame,
    historical_df: pd.DataFrame,
    date_col="Posting_Date",
    material_col="Material",
    quantity_col="Quantity",
    movement_type_col="Movement_Type",
    valid_movement_types=["201", "261", "281"],
    month_threshold=10
):

    try:
        rep_materials = result_df["Material"].unique()
        df = historical_df[
            historical_df[movement_type_col].isin(valid_movement_types) &
            historical_df[material_col].isin(rep_materials)
        ].copy()

        df[date_col] = pd.to_datetime(df[date_col], errors="coerce")

        today = datetime.today()
        year, month = today.year, today.month

        if month >= month_threshold:
            year_ranges = {
                "Y-1": (f"{year}-01-01", today.strftime("%Y-%m-%d")),
                "Y-2": (f"{year-1}-01-01", f"{year-1}-12-31"),
                "Y-3": (f"{year-2}-01-01", f"{year-2}-12-31")
            }
        else:
            year_ranges = {
                "Y-1": (f"{year-1}-01-01", f"{year-1}-12-31"),
                "Y-2": (f"{year-2}-01-01", f"{year-2}-12-31"),
                "Y-3": (f"{year-3}-01-01", f"{year-3}-12-31")
            }

        for label, (start, end) in year_ranges.items():
            # Normalize timezones for comparison
            start_dt = pd.to_datetime(start).tz_localize(None)
            end_dt = pd.to_datetime(end).tz_localize(None)
            df_date_normalized = df[date_col].dt.tz_localize(None)
            
            mask = (df_date_normalized >= start_dt) & (df_date_normalized <= end_dt)
            yearly = df[mask].groupby(material_col)[quantity_col].sum().rename(label)
            result_df = result_df.merge(yearly, on=material_col, how="left")
            result_df[label].fillna(0, inplace=True)

        result_df["Total Quantity"] = result_df[["Y-1", "Y-2", "Y-3"]].sum(axis=1)
        result_df["Consumption Status"] = result_df.apply(
            lambda r: "Consumable" if all(r[c] > 0 for c in ["Y-1", "Y-2", "Y-3"]) else "Non-Consumable",
            axis=1
        )
        return result_df

    except Exception as e:
        logger.error(f"❌ Error during consumption classification: {e}")
        raise

# Apply classification
logger.info("📊 Classifying consumption status...")
df_HC_sel = df_HC_dd.drop(columns=["Plant"], errors="ignore")

try:
    output_df = classify_consumption_on_replenishable(df_HC_sel, df_HC_sel)
    logger.info("✔ Consumption classification complete")
except Exception as e:
    logger.error(f"❌ Error while computing consumption classification: {e}")
    raise

# ==========================================================
# Step 6: Equipment Criticality
# ==========================================================
try:
    logger.info("⚡ Computing equipment criticality...")

    CRITICAL_CODES = {"A", "S"}

    def compute_criticality(codes):
        # Normalize and remove blanks
        cleaned = [str(c).strip().upper() for c in codes if pd.notna(c) and str(c).strip() != ""]
        
        # Case 1: All Blank → Keep blank
        if len(cleaned) == 0:
            return ""
        
        # Case 2: Any A or S → Critical
        if any(code in CRITICAL_CODES for code in cleaned):
            return "Critical"
        
        # Case 3: Otherwise → Non-Critical
        return "Non-Critical"

    material_flags = (
        df_EQC_dd.groupby("Material", as_index=False)["Equipment_Criticality"]
        .apply(lambda x: compute_criticality(x))
        .rename(columns={"Equipment_Criticality": "Final_Criticality"})
    )

    df_EQ_crit = df_EQC_dd.merge(material_flags, on="Material", how="left")
    logger.info("✔ Equipment criticality computed successfully")

except Exception as e:
    logger.error(f"❌ Error computing equipment criticality: {e}")
    raise

# ==========================================================
# Step 7: Material Category Logic
# ==========================================================
try:
    logger.info("🏷 Classifying material categories...")

    def classify_material_status(status):
        if pd.isna(status): return "Normal"
        s = str(status).strip().upper()
        return "Normal" if s in ["", "NS", "RR"] else "Blocked/Repairable"

    df_MI_dd["Material_Category"] = df_MI_dd["Material_Status"].apply(classify_material_status)
    logger.info("✔ Material category classification complete")

except Exception as e:
    logger.error(f"❌ Error classifying material category: {e}")
    raise

# ==========================================================
# Step 8: Final Merging of All Layers
# ==========================================================
try:
    logger.info("🔗 Merging all layers into final dataset...")

    df_sel_MI = df_MI_dd[["Material", "Plant", "MRP_Type", "Material_Status", "Material_Category"]]
    df_MPD_sel = df_MPD_dd[["Material", "Plant", "Moving_price"]]
    df_HC_sel = output_df[["Material", "Consumption Status"]]
    df_EQ_sel = df_EQ_crit[["Material", "Plant", "Equipment_Criticality", "Final_Criticality"]]

    df_final = (
        df_MCS_la
        .merge(df_MPD_sel, on=["Material", "Plant"], how="left")
        .merge(df_HC_sel, on="Material", how="left")
        .merge(df_EQ_sel, on=["Material", "Plant"], how="left")
        .merge(df_sel_MI, on=["Material", "Plant"], how="left")
    )

    df_final["Category"] = df_final.apply(
        lambda r: (
            "Consumable" if str(r["Consumption Status"]).lower() == "consumable" else "Non-Consumable"
        ) + " - " + (
            "Critical" if str(r["Final_Criticality"]).lower() == "critical" else "Non-Critical"
        ),
        axis=1
    )

    df_final.drop_duplicates(inplace=True)
    logger.info(f"✔ Final merged dataset ready: {df_final.shape}")

except Exception as e:
    logger.error(f"❌ Error merging final dataset: {e}")
    raise

# ==========================================================
# Step 9: Load to BigQuery
# ==========================================================
project_id = "sgc-dev-mro"
dataset_id = "PBI_IntermediateLayer_Validation"
table_id = "Material_Categories"
table_ref = f"{project_id}.{dataset_id}.{table_id}"

logger.info("⬆ Uploading data to BigQuery...")

try:
    client.get_table(table_ref)
    table_exists = True
    logger.info("✔ Table exists. It will be overwritten.")
except Exception:
    table_exists = False
    logger.info("ℹ Table does not exist. It will be created.")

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
    logger.info("🎉 BigQuery upload completed successfully!")

except Exception as e:
    logger.error(f"❌ BigQuery upload failed: {e}")
    raise

logger.info("🏁 Script Completed Successfully!")
