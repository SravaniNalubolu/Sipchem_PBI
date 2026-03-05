# =================================================================================================
# 🚀 Historical Consumption Processing Script (With Centralized Logging)
# =================================================================================================

import pandas as pd
import numpy as np
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload, log_exception, safe_execute, initialize_logging

# =================================================================================================
# 0️⃣ CONFIGURE ENHANCED LOGGING WITH FULL TRACEBACK
# =================================================================================================
initialize_logging()
logger = get_logger(__name__)
section(logger, "Historical Consumption Processing Started")


# =================================================================================================
# 1️⃣ Import Shared BigQuery Client
# =================================================================================================
try:
    from BQ_Connection_MRO_Validation import client
    logger.info("✅ Using shared BigQuery client successfully")
except Exception as e:
    log_exception(logger, "Failed to import shared BigQuery client")
    raise

# =================================================================================================
# 2️⃣ Queries
# =================================================================================================
queries = {
    "HC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Historical_Consumption`;",
    "MI": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Information`;",
    "PLO": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Planned_Orders`;",
    "MPD": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Material_Price_Data`;",
    "WPMC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;",
}

# =================================================================================================
# 2️⃣ Helper: Safe Query Loader
# =================================================================================================
def load_table(query_name, query):
    try:
        logger.info(f"Loading table: {query_name}")
        df = client.query(query).to_dataframe()
        df_info(logger, df, query_name)
        return df
    except Exception as e:
        log_exception(logger, f"FAILED loading {query_name}")
        raise

# Load all tables
df_HC = load_table("Historical_Consumption", queries["HC"])
df_MI = load_table("Material_Information", queries["MI"])
df_PLO = load_table("Planned_Orders", queries["PLO"])
df_MPD = load_table("Material_Price_Data", queries["MPD"])
df_WPMC = load_table("WP_Material_Code", queries["WPMC"])


# =================================================================================================
# 3️⃣ Clean Material Columns
# =================================================================================================
def clean_material(df, col="Material"):
    try:
        old_nulls = df[col].isna().sum()
        df[col] = df[col].astype(str).str.lstrip("0")
        logger.info(f"Cleaned material column '{col}'. Nulls before clean: {old_nulls}")
        return df
    except Exception as e:
        log_exception(logger, f"Error cleaning material column '{col}'")
        raise

df_HC = clean_material(df_HC, "Material")
df_MI = clean_material(df_MI, "Material")
df_PLO = clean_material(df_PLO, "Material")
df_MPD = clean_material(df_MPD, "Material")

df_OPR_col = "Material_Number"
if df_OPR_col in df_HC.columns:
    df_HC = clean_material(df_HC, df_OPR_col)


# =================================================================================================
# 4️⃣ Drop Duplicates
# =================================================================================================
def deduplicate(df, name):
    before = len(df)
    df = df.drop_duplicates()
    after = len(df)
    logger.info(f"Deduped {name}: {before} → {after}")
    return df

df_HC_dd = deduplicate(df_HC, "Historical_Consumption")
df_MI_dd = deduplicate(df_MI, "Material_Information")
df_PLO_dd = deduplicate(df_PLO, "Planned_Orders")
df_MPD_dd = deduplicate(df_MPD, "Material_Price_Data")
df_WPMC_clean = df_WPMC.copy()


# =================================================================================================
# 5️⃣ Material Code Integration (Old→New Material Mapping)
# =================================================================================================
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
    df_HC_dd = apply_old_new_material_mapping(df_HC_dd, df_WPMC_clean)
    df_MI_dd = apply_old_new_material_mapping(df_MI_dd, df_WPMC_clean)
    df_PLO_dd = apply_old_new_material_mapping(df_PLO_dd, df_WPMC_clean)
    df_MPD_dd = apply_old_new_material_mapping(df_MPD_dd, df_WPMC_clean)
    
    # Rename columns back to original names
    df_HC_dd.drop(columns=["Material", "Plant"], inplace=True)
    df_MI_dd.drop(columns=["Material", "Plant"], inplace=True)
    df_PLO_dd.drop(columns=["Material", "Plant"], inplace=True)
    df_MPD_dd.drop(columns=["Material", "Plant"], inplace=True)

    df_HC_dd.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MI_dd.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_PLO_dd.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    df_MPD_dd.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed for all datasets")

except Exception as e:
    log_exception(logger, "Error during material code mapping")
    raise

# =================================================================================================
# 6️⃣ Convert Posting Dates
# =================================================================================================
try:
    # Create a copy to avoid SettingWithCopyWarning
    df_HC_dd = df_HC_dd.copy()
    df_HC_dd.loc[:, "Posting_Date_dt"] = pd.to_datetime(
        df_HC_dd["Posting_Date"], format="%Y%m%d", errors="coerce"
    )
    df_HC_dd.loc[:, "Year"] = df_HC_dd["Posting_Date_dt"].dt.year
    logger.info("Posting_Date converted successfully")
except Exception as e:
    log_exception(logger, "Posting date conversion failed")
    raise


# =================================================================================================
# 6️⃣ Function: Check 3-Year Consecutive Streak
# =================================================================================================
def has_3_year_streak(years):
    try:
        years = sorted(set(y for y in years if not pd.isna(y)))
        for i in range(len(years) - 2):
            if years[i+1] == years[i] + 1 and years[i+2] == years[i] + 2:
                return True
        return False
    except Exception as e:
        log_exception(logger, "Error in streak calculation")
        return False


# =================================================================================================
# 7️⃣ Classify Consumable / Non-Consumable
# =================================================================================================
try:
    agg = df_HC_dd.groupby(["Material", "Plant"])["Year"].apply(list).reset_index()
    agg["consumption_status"] = agg["Year"].apply(
        lambda x: "Consumable" if has_3_year_streak(x) else "Non-Consumable"
    )
    logger.info("Consumption classification completed")
except Exception as e:
    log_exception(logger, "Error computing consumption classification")
    raise


# =================================================================================================
# 8️⃣ Merge Back
# =================================================================================================
try:
    # Merge with suffixes to handle column conflicts
    final_df = df_HC_dd.merge(agg, on=["Material", "Plant"], how="left", suffixes=('', '_agg'))
    logger.info(f"Merged HC + Consumption Status → {final_df.shape}")
except Exception as e:
    log_exception(logger, "Error merging consumption status back")
    raise


# =================================================================================================
# 9️⃣ Merge with MI, PLO, MPD
# =================================================================================================
try:
    # Create a clean copy for deduplication - preserve the original Year column
    final_df_clean = final_df.copy()
    
    # Identify and handle columns with unhashable types (lists, dicts, etc.)
    columns_to_drop = []
    for col in final_df_clean.columns:
        try:
            # Try to hash a sample of the column to check for unhashable types
            sample = final_df_clean[col].dropna().head(100)
            if len(sample) > 0:
                # Try to create a set (which requires hashable elements)
                _ = set(sample)
        except (TypeError, ValueError):
            logger.warning(f"⚠️ Column '{col}' contains unhashable types, will be dropped before deduplication")
            columns_to_drop.append(col)
    
    # Drop problematic columns before deduplication (but preserve the original Year column)
    if columns_to_drop:
        # Make sure we don't drop the original Year column
        columns_to_drop = [col for col in columns_to_drop if col != 'Year']
        final_df_clean = final_df_clean.drop(columns=columns_to_drop, errors='ignore')
        logger.info(f"Dropped columns with unhashable types: {columns_to_drop}")
    
    # Now safely drop duplicates
    final_df_clean = final_df_clean.drop_duplicates()
    
    df_HC_PLO = final_df_clean.merge(
        df_PLO_dd[["Material", "Plant", "MRP_Controller_Type"]],
        on=["Material", "Plant"], how="left"
    )
    logger.info(f"📊 After PLO merge: {len(df_HC_PLO.columns)} columns")
    
    df_HC_PLO_MI = df_HC_PLO.merge(
        df_MI_dd[["Material", "Plant", "MRP_Type", "Material_Status"]],
        on=["Material", "Plant"], how="left"
    )
    logger.info(f"📊 After MI merge: {len(df_HC_PLO_MI.columns)} columns")
    
    df_HC_PLO_MI_PD = df_HC_PLO_MI.merge(
        df_MPD_dd[["Material", "Plant", "Moving_price"]],
        on=["Material", "Plant"], how="left"
    )
    logger.info(f"📊 After MPD merge: {len(df_HC_PLO_MI_PD.columns)} columns")

    df_HC_PLO_MI_PD["Material_Value"] = df_HC_PLO_MI_PD["Quantity"] * df_HC_PLO_MI_PD["Moving_price"]

    # Log all columns before cleanup for debugging
    logger.info(f"📊 Columns before cleanup ({len(df_HC_PLO_MI_PD.columns)}): {list(df_HC_PLO_MI_PD.columns)}")
    
    # Clean up any duplicate columns that might have been created during merges
    # Remove columns with suffixes like '_agg', '_x', '_y' that aren't needed
    columns_to_keep = [col for col in df_HC_PLO_MI_PD.columns if not col.endswith(('_agg', '_x', '_y'))]
    
    if len(columns_to_keep) < len(df_HC_PLO_MI_PD.columns):
        dropped_columns = [col for col in df_HC_PLO_MI_PD.columns if col not in columns_to_keep]
        logger.info(f"🧹 Cleaning duplicate columns:")
        logger.info(f"   • Keeping {len(columns_to_keep)} of {len(df_HC_PLO_MI_PD.columns)} columns")
        logger.info(f"   • Dropped columns: {dropped_columns}")
        df_HC_PLO_MI_PD = df_HC_PLO_MI_PD[columns_to_keep]
    else:
        logger.info(f"✅ No duplicate columns found. Keeping all {len(df_HC_PLO_MI_PD.columns)} columns")

    # Validate that we have the expected 14 columns
    expected_columns = ['Material', 'Plant', 'Movement_Type', 'Material_Type', 'Quantity',
                       'Posting_Date', 'Posting_Date_dt', 'Year', 'consumption_status',
                       'MRP_Controller_Type', 'MRP_Type', 'Material_Status', 'Moving_price',
                       'Material_Value']
    
    missing_columns = [col for col in expected_columns if col not in df_HC_PLO_MI_PD.columns]
    if missing_columns:
        logger.warning(f"⚠️ Missing expected columns: {missing_columns}")
        logger.info(f"📊 Current columns: {list(df_HC_PLO_MI_PD.columns)}")
    else:
        logger.info(f"✅ All expected 14 columns present")

    logger.info(f"📊 Final merged DF shape: {df_HC_PLO_MI_PD.shape}")
    logger.info(f"📊 Final columns ({len(df_HC_PLO_MI_PD.columns)}): {list(df_HC_PLO_MI_PD.columns)}")

except Exception as e:
    log_exception(logger, "Error merging final datasets")
    raise


# =================================================================================================
# 🔟 Upload Tables to BigQuery (SIMPLIFIED - like Jupyter notebook)
# =================================================================================================
tables_to_upload = [
    ("Historical_Consumption", df_HC_PLO_MI_PD),
    ("Price_Data", df_MPD_dd),
]

for table_name, df in tables_to_upload:
    table_ref = f"{client.project}.PBI_IntermediateLayer_Validation.{table_name}"

    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"Table exists → Overwriting: {table_name}")
    except Exception:
        table_exists = False
        logger.info(f"Table will be created: {table_name}")

    try:
        # SIMPLIFIED: No complex data type conversion, just upload like Jupyter notebook
        # The Jupyter notebook code works without any special conversion
        write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY
        
        job_config = bigquery.LoadJobConfig(
            write_disposition=write_mode,
            autodetect=True
        )
        
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()

        log_table_upload(logger, df, table_name, "upload")
        logger.info(f"✅ Uploaded `{table_name}` successfully")

    except Exception as e:
        log_exception(logger, f"FAILED uploading `{table_name}`")
