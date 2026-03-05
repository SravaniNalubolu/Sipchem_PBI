#!/usr/bin/env python3
# ================================================================
# 🚀 Inventory KPI Processing Script
# Purpose: Process inventory KPIs with MDG data and SLA information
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
section(logger, "Inventory KPI Processing Started")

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
# 2️⃣ Define SQL Queries
# ================================================================
queries = {
    "RA": "SELECT * FROM `sgc-dev-mro.UI.recommendation_audit`;",
    "M": "SELECT * FROM `sgc-dev-mro.UI.Master_Table`;",
    "MDG": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.MDG_DATA`;",
    "OPR": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;",
    "HR": "SELECT * FROM `sgc-dev-mro.UI.Historical_Recommendations`;",
    "HMT": "SELECT * FROM `sgc-dev-mro.UI.Historical_Master_Table`;",
    "WPMC": "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"
}

# ================================================================
# 3️⃣ Load Data from BigQuery
# ================================================================
dfs = {}

for name, query in queries.items():
    try:
        logger.info(f"⏳ Loading table: {name}")
        if name in ["MDG", "OPR", "HR"]:
            dfs[name] = client.query_and_wait(query).to_dataframe()
        else:
            dfs[name] = client.query(query).to_dataframe()
        df_info(logger, dfs[name], name)
    except Exception as e:
        log_exception(logger, f"FAILED loading {name}")
        raise

df_RA = dfs["RA"]
df_M = dfs["M"]
df_MDG = dfs["MDG"]
df_OPR = dfs["OPR"]
df_HR = dfs["HR"]
df_HMT = dfs["HMT"]
df_WPMC = dfs["WPMC"]

# ================================================================
# 4️⃣ Load SLA CSV Data
# ================================================================
try:
    logger.info("📁 Loading SLA CSV data")
    df_SLA = pd.read_csv("SLA.csv")
    df_info(logger, df_SLA, "SLA")
except Exception as e:
    log_exception(logger, "Failed to load SLA.csv")
    raise

# ================================================================
# 5️⃣ Data Cleaning and Normalization
# ================================================================
try:
    logger.info("🧹 Cleaning and normalizing data")
    
    # Normalize material numbers by stripping leading zeros
    df_M["material_number"] = df_M["material_number"].astype(str).str.lstrip("0")
    df_OPR["Material_Number"] = df_OPR["Material_Number"].astype(str).str.lstrip("0")
    df_MDG["Material_Number"] = df_MDG["Material_Number"].astype(str).str.lstrip("0")
    
    # Rename columns for consistency
    df_M = df_M.rename(columns={"material_number": "Material_Number"})
    df_M = df_M.rename(columns={"planned_order_number": "po_number"})
    df_OPR = df_OPR.rename(columns={"Plant": "plant"})
    
    # Convert dates
    df_M['date_of_Application_Executed'] = pd.to_datetime(df_M['date_of_Application_Executed']).dt.date
    df_MDG['Created_On'] = pd.to_datetime(df_MDG['Created_On']).dt.date
    
    logger.info("✅ Data cleaning completed")
except Exception as e:
    log_exception(logger, "Error during data cleaning")
    raise

# ================================================================
# 6️⃣ Deduplication
# ================================================================
try:
    logger.info("🔍 Removing duplicates")
    df_SLA_dd = df_SLA.drop_duplicates()
    df_RA_dd = df_RA.drop_duplicates()
    df_M_dd = df_M.drop_duplicates()
    df_MDG_dd = df_MDG.drop_duplicates()
    df_OPR_dd = df_OPR.drop_duplicates()
    
    logger.info("✅ Deduplication completed")
except Exception as e:
    log_exception(logger, "Error during deduplication")
    raise

# ================================================================
# 7️⃣ Column Selection and Material Categorization
# ================================================================
try:
    logger.info("🏷️ Processing material categories")
    
    # Select relevant columns from Master Table
    columns_to_drop = [
        "Y_1", "Y_2", "Y_3", "Total_Quantity", "WO_Covers_Supply", 
        "WO_Meets_ROP", "Update_MRP_Type", "Is_it_TAM_order", 
        "calculated_planned_order_qty", "Is_With_Suitable_Stock_Level", 
        "Create_SLC", "Need_PR_After_SLC", "Final_PR_Quantity"
    ]
    df_M_sel = df_M_dd.drop(columns=columns_to_drop, errors='ignore')
    
    # Select relevant columns from Open PRs
    df_OPR_sel = df_OPR_dd.drop(columns=["Type", "category", "description", "Date_Of_Latest_Update"], errors='ignore')
    
    logger.info("✅ Column selection completed")
except Exception as e:
    log_exception(logger, "Error during material categorization")
    raise

# ================================================================
# 8️⃣ Material Code Integration (Old→New Material Mapping)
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
                "Material_Number": "Original Material Number",
                "plant": "Original Plant"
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

    # Apply mapping to Open PR data
    df_OPR_sel = apply_old_new_material_mapping(df_OPR_sel, df_WPMC)
    
    # Rename columns back to original names
    df_OPR_sel.drop(columns=["Material", "Plant"], inplace=True)
    df_OPR_sel.rename(columns={"Original Material Number": "Material_Number", "Original Plant": "plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed for Open PR data")

except Exception as e:
    log_exception(logger, "Error during material code mapping")
    raise

# ================================================================
# 9️⃣ Material Categorization
# ================================================================
try:
    logger.info("🏷️ Processing material categories")
    
    # Material categorization function
    def categorize(row):
        def to_bool(val):
            """Convert mixed types safely to boolean."""
            if pd.isna(val):
                return False
            if isinstance(val, bool):
                return val
            val_str = str(val).strip().lower()
            return val_str in ["true", "yes", "y", "1"]
        
        consumable = "Consumable" if to_bool(row.get("Is_Consumable")) else "Non-Consumable"
        replenish = "Replenishable" if to_bool(row.get("Is_Replenishable")) else "Non-Replenishable"
        criticality = "Critical" if to_bool(row.get("Is_Critical")) else "Non-Critical"
        
        return f"{consumable} - {replenish} - {criticality}"
    
    # Apply categorization
    df_M_sel['Material Category'] = df_M_sel.apply(categorize, axis=1)
    
    logger.info("✅ Material categorization completed")
except Exception as e:
    log_exception(logger, "Error during material categorization")
    raise

# ================================================================
# 8️⃣ Merge Master Table with Recommendation Audit
# ================================================================
try:
    logger.info("🔗 Merging Master Table with Recommendation Audit")
    df_M_audit = pd.merge(df_M_sel, df_RA_dd, on=["po_number"], how="left")
    df_info(logger, df_M_audit, "Master_Audit")
except Exception as e:
    log_exception(logger, "Error merging Master Table with Recommendation Audit")
    raise

# ================================================================
# 9️⃣ Merge with MDG Data (with date condition)
# ================================================================
try:
    logger.info("🔗 Merging with MDG data with date condition")
    
    # Ensure correct datatypes
    df_M_audit["Material_Number"] = df_M_audit["Material_Number"].astype(str)
    df_MDG_dd["Material_Number"] = df_MDG_dd["Material_Number"].astype(str)
    
    # Ensure datetime formats
    df_M_audit["date_of_Application_Executed"] = pd.to_datetime(df_M_audit["date_of_Application_Executed"], errors="coerce")
    df_MDG["Created_On"] = pd.to_datetime(df_MDG["Created_On"], errors="coerce")
    
    # Left join on Material_Number
    df_merged = pd.merge(df_M_audit, df_MDG, on="Material_Number", how="left")
    
    # Identify where Application_Executed > Created_On
    condition = df_merged["date_of_Application_Executed"] > df_merged["Created_On"]
    
    # Nullify MDG columns when condition is True
    cols_to_null = [
        "Change_Request_Number", "Change_Request_Type", "Change_Request_Status",
        "Created_On", "Created_By"
    ]
    df_merged.loc[condition, cols_to_null] = np.nan
    
    # Create flag for tracking
    df_merged["Condition_Matched"] = condition
    
    logger.info("✅ MDG data merge completed")
except Exception as e:
    log_exception(logger, "Error during MDG data merge")
    raise

# ================================================================
# 🔟 Merge with Open PR Data (with date condition)
# ================================================================
try:
    logger.info("🔗 Merging with Open PR data with date condition")
    
    # Ensure datetime formats
    df_merged["date_of_Application_Executed"] = pd.to_datetime(df_merged["date_of_Application_Executed"], errors="coerce")
    df_OPR_sel["PR_DATE"] = pd.to_datetime(df_OPR_sel["PR_DATE"], errors="coerce")
    
    # Ensure plant columns are strings
    df_merged["plant"] = df_merged["plant"].astype(str)
    df_OPR_sel["plant"] = df_OPR_sel["plant"].astype(str)
    
    # Left join on Material_Number and plant
    df_merged1 = pd.merge(df_merged, df_OPR_sel, on=["Material_Number", "plant"], how="left")
    
    # Normalize timezones for comparison
    df_merged1["date_of_Application_Executed"] = pd.to_datetime(
        df_merged1["date_of_Application_Executed"], errors="coerce"
    ).dt.tz_localize(None)
    df_merged1["PR_DATE"] = pd.to_datetime(
        df_merged1["PR_DATE"], errors="coerce"
    ).dt.tz_localize(None)
    
    # Identify where Application_Executed > PR_DATE
    condition = df_merged1["date_of_Application_Executed"] > df_merged1["PR_DATE"]
    
    # Nullify OPR columns when condition is True
    cols_to_null = [
        "OPR_Quantity", "Quantity_Requested", "Order_Quantity",
        "Open_PR", "PR_DATE"
    ]
    df_merged1.loc[condition, cols_to_null] = np.nan
    
    # Create flag for tracking
    df_merged1["Condition_Matched"] = condition
    
    logger.info("✅ Open PR data merge completed")
except Exception as e:
    log_exception(logger, "Error during Open PR data merge")
    raise

# ================================================================
# 1️⃣1️⃣ Process SLA Data
# ================================================================
try:
    logger.info("📊 Processing SLA data")
    
    # Merge OPR with SLA data
    df_SLA_OPR = pd.merge(df_OPR_dd, df_SLA, on=["Type"], how="left")
    
    # Select final columns
    df_Final = df_SLA_OPR[["Material_Number", "Type", "CATEGORY", "Description type", "New SLA (Days)", "Description Name"]]
    df_Final = df_Final.rename(columns={"New SLA (Days)": "New SLA in Days"})
    
    logger.info("✅ SLA data processing completed")
except Exception as e:
    log_exception(logger, "Error during SLA data processing")
    raise

# ================================================================
# 1️⃣2️⃣ Final Merge with SLA Data
# ================================================================
try:
    logger.info("🔗 Final merge with SLA data")
    
    df_M_audit_MDG_SLA = pd.merge(df_merged1, df_Final, on=["Material_Number"], how="left")
    
    # Convert dates to proper format
    df_M_audit_MDG_SLA["date_of_Application_Executed"] = pd.to_datetime(
        df_M_audit_MDG_SLA["date_of_Application_Executed"], errors="coerce"
    ).dt.date
    df_M_audit_MDG_SLA["Created_On"] = pd.to_datetime(
        df_M_audit_MDG_SLA["Created_On"], errors="coerce"
    ).dt.date
    
    df_info(logger, df_M_audit_MDG_SLA, "Final_Merge")
    
    logger.info("✅ Final merge completed")
except Exception as e:
    log_exception(logger, "Error during final merge")
    raise

# ================================================================
# 1️⃣3️⃣ Upload to BigQuery
# ================================================================
try:
    logger.info("⬆ Uploading to BigQuery")
    
    project_id = "sgc-dev-mro"
    dataset_id = "PBI_IntermediateLayer_Validation"
    table_id = "M_audit_MDG_SLA"
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    
    # Check if table exists
    try:
        client.get_table(table_ref)
        table_exists = True
        logger.info(f"Table `{table_id}` already exists. It will be overwritten.")
    except Exception:
        table_exists = False
        logger.info(f"Table `{table_id}` does not exist. It will be created.")
    
    # Configure job mode dynamically
    write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY
    
    # Configure schema for date fields
    job_config = bigquery.LoadJobConfig(
        write_disposition=write_mode,
        schema=[
            bigquery.SchemaField("date_of_Application_Executed", "DATE"),
            bigquery.SchemaField("generated_planned_order_created_date", "DATE"),
            bigquery.SchemaField("Created_On", "DATE"),
            bigquery.SchemaField("action_timestamp", "TIMESTAMP"),
        ]
    )
    
    # Load DataFrame
    job = client.load_table_from_dataframe(df_M_audit_MDG_SLA, table_ref, job_config=job_config)
    job.result()  # Wait for job to complete
    
    log_table_upload(logger, df_M_audit_MDG_SLA, table_id, "upload")
    
    if table_exists:
        logger.info(f"✅ Table `{table_id}` overwritten successfully in dataset `{dataset_id}`.")
    else:
        logger.info(f"✅ Table `{table_id}` created successfully in dataset `{dataset_id}`.")
        
except Exception as e:
    log_exception(logger, "Failed to upload data to BigQuery")
    raise

# ================================================================
# 🎉 Completion
# ================================================================
logger.info("🎉 Inventory KPI processing completed successfully!")
