#!/usr/bin/env python3
# ================================================================
# 🚀 Work Orders Processing Script
# Purpose: Process work orders with priority change detection and criticality analysis
# ================================================================

import pandas as pd
import numpy as np
from datetime import datetime, date, timedelta
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload, log_exception, safe_execute, initialize_logging

# ================================================================
# 0️⃣ CONFIGURE ENHANCED LOGGING WITH FULL TRACEBACK
# ================================================================
initialize_logging()
logger = get_logger(__name__)
section(logger, "Work Orders Processing Started")

# ================================================================
# 1️⃣ CONFIGURATION
# ================================================================
PROJECT = "sgc-dev-mro"
DATASET = "PBI_IntermediateLayer_Validation"
BACKUP_TABLE = f"{PROJECT}.{DATASET}.work_orders_backup"
OUTPUT_TABLE = f"{PROJECT}.{DATASET}.WorkOrder_Priority_Changes"
PLANT_FILTER = "2500"

# ================================================================
# 2️⃣ Import Shared BigQuery Client
# ================================================================
try:
    from BQ_Connection_MRO_Validation import client
    logger.info("✅ Using shared BigQuery client successfully")
except Exception as e:
    log_exception(logger, "Failed to import shared BigQuery client")
    raise

# ================================================================
# 3️⃣ Load Data from BigQuery
# ================================================================
try:
    logger.info("⏳ Loading Work_Order table")
    q_won = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Work_Order`;"
    df_WON = client.query(q_won).to_dataframe()
    df_info(logger, df_WON, "Work_Order")
except Exception as e:
    log_exception(logger, "ERROR: could not load Work_Order table")
    raise

try:
    logger.info("⏳ Loading Open_PRs table")
    q_pr = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.Open_PRs`;"
    df_WON_PR = client.query(q_pr).to_dataframe()
    df_info(logger, df_WON_PR, "Open_PRs")
except Exception as e:
    logger.warning("⚠️ Could not load Open_PRs table - continuing without PR data")
    df_WON_PR = pd.DataFrame()

try:
    logger.info("⏳ Loading WP_Material_Code table")
    q_WPMC = "SELECT * FROM `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"
    df_WPMC = client.query(q_WPMC).to_dataframe()
    df_info(logger, df_WPMC, "WP_Material_Code")
except Exception as e:
    logger.warning("⚠️ Could not load WP_Material_Code table - continuing without material code mapping")
    df_WPMC = pd.DataFrame()

# ================================================================
# 4️⃣ Data Cleaning and Normalization
# ================================================================
try:
    logger.info("🧹 Cleaning and normalizing work order data")
    
    def clean_df(df: pd.DataFrame, plant_filter: str = "2500") -> pd.DataFrame:
        if df is None or df.shape[0] == 0:
            return pd.DataFrame()

        df = df.copy()

        # Standard cleanup
        for col in ["Order", "Work_Order_Priority", "Material", "Plant", "Equipment", "Criticality", "Different_Qty"]:
            if col in df.columns:
                df[col] = df[col].astype(str).str.strip().replace({"nan": None})

        # Remove leading zero in Material and Plant
        for col in ["Material", "Plant"]:
            if col in df.columns:
                df[col] = df[col].astype(str).str.lstrip("0").replace({"nan": None})

        # Filter Plant
        if "Plant" in df.columns and plant_filter:
            df = df[df["Plant"] == plant_filter]

        df.drop_duplicates(inplace=True)
        df.reset_index(drop=True, inplace=True)
        return df

    # Clean main datasets
    df_today_filtered = clean_df(df_WON, plant_filter="2500")
    df_WON_PR_clean = clean_df(df_WON_PR, plant_filter="2500")
    
    logger.info("✅ Data cleaning completed")
except Exception as e:
    log_exception(logger, "Error during data cleaning")
    raise

# ================================================================
# 4️⃣ Material Code Integration (Old→New Material Mapping)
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

    # Apply mapping to work order data if WP_Material_Code is available
    if not df_WPMC.empty:
        df_today_filtered = apply_old_new_material_mapping(df_today_filtered, df_WPMC)
        
        # Rename columns back to original names
        df_today_filtered.drop(columns=["Material", "Plant"], inplace=True)
        df_today_filtered.rename(columns={"Original Material Number": "Material", "Original Plant": "Plant"}, inplace=True)
        
        logger.info("✅ Material code mapping completed for work orders")
    else:
        logger.info("ℹ️ No WP_Material_Code data available, skipping material code mapping")

except Exception as e:
    log_exception(logger, "Error during material code mapping")
    raise

# ================================================================
# 5️⃣ Criticality Analysis
# ================================================================
try:
    logger.info("🔍 Performing criticality analysis")
    
    CRITICAL_CODES = {"A", "S"}

    def compute_final_criticality(codes):
        # Remove blanks and normalize
        valid = [str(c).strip().upper() for c in codes if pd.notna(c)]
        if not valid:
            return None
        if any(c in CRITICAL_CODES for c in valid):
            return "Critical"
        return "Non-Critical"

    # Compute material-level criticality
    material_criticality_map = (
        df_today_filtered.groupby('Material')['Criticality']
        .apply(compute_final_criticality)
        .to_dict()
    )

    # Map back to dataframe
    df_today_filtered['Final_Criticality'] = df_today_filtered['Material'].map(material_criticality_map)
    
    logger.info("✅ Criticality analysis completed")
except Exception as e:
    log_exception(logger, "Error during criticality analysis")
    raise

# ================================================================
# 6️⃣ Load Yesterday's Backup for Comparison
# ================================================================
try:
    logger.info("📊 Loading yesterday's backup for comparison")
    
    try:
        df_yesterday = client.query(f"SELECT * FROM `{BACKUP_TABLE}`").to_dataframe()
        df_yesterday = clean_df(df_yesterday, plant_filter=PLANT_FILTER)
        logger.info(f"✅ Loaded yesterday's backup from {BACKUP_TABLE} (rows: {len(df_yesterday)})")
    except Exception as e:
        df_yesterday = pd.DataFrame()
        logger.info(f"⚠️ Yesterday's backup not found: {e}")
    
except Exception as e:
    log_exception(logger, "Error loading yesterday's backup")
    raise

# ================================================================
# 7️⃣ Priority Change Detection
# ================================================================
try:
    logger.info("🔄 Detecting priority changes")
    
    def detect_change_type(old_val, new_val):
        old = str(old_val).lower() if pd.notna(old_val) else ""
        new = str(new_val).lower() if pd.notna(new_val) else ""
        if old == "emergency" and new != "emergency":
            return "Emergency → Other"
        elif old != "emergency" and new == "emergency":
            return "Other → Emergency"
        return "Other → Other"

    df_changed = pd.DataFrame()

    if not df_yesterday.empty:
        df_compare = pd.merge(
            df_yesterday[["Order", "Work_Order_Priority"]].rename(columns={"Work_Order_Priority": "Work_Order_Priority_Old"}),
            df_today_filtered[["Order", "Work_Order_Priority"]].rename(columns={"Work_Order_Priority": "Work_Order_Priority_New"}),
            on="Order", how="inner"
        )

        df_changed = df_compare[df_compare["Work_Order_Priority_Old"] != df_compare["Work_Order_Priority_New"]].copy()

        if not df_changed.empty:
            df_changed["Date"] = date.today()
            df_changed = df_changed.merge(df_today_filtered, on="Order", how="left")
            df_changed["Priority_Change_Type"] = df_changed.apply(
                lambda r: detect_change_type(r.Work_Order_Priority_Old, r.Work_Order_Priority_New), axis=1
            )
            logger.info(f"✅ Found {len(df_changed)} priority changes")
        else:
            logger.info("ℹ️ No priority changes detected")
    else:
        logger.info("ℹ️ No yesterday data for comparison")
    
except Exception as e:
    log_exception(logger, "Error during priority change detection")
    raise

# ================================================================
# 8️⃣ Material-based Has_PR Logic
# ================================================================
try:
    logger.info("📋 Adding PR status to work orders")
    
    if not df_WON_PR_clean.empty and "Material" in df_WON_PR_clean.columns:
        df_WON_PR_clean["Open_PR"] = 1
        df_pr_lookup = df_WON_PR_clean[["Material", "Open_PR"]].drop_duplicates()
        logger.info(f"✅ Found {len(df_pr_lookup)} materials with open PRs")
    else:
        df_pr_lookup = pd.DataFrame(columns=["Material", "Open_PR"])
        logger.info("ℹ️ No open PRs found")

    # Apply lookup to BOTH dataframes
    if not df_changed.empty:
        df_changed = df_changed.merge(df_pr_lookup, on="Material", how="left")
        df_changed["Has_PR"] = df_changed["Open_PR"].fillna(0).astype(int)
        df_changed.drop(columns=["Open_PR"], inplace=True, errors="ignore")

    df_today_filtered = df_today_filtered.merge(df_pr_lookup, on="Material", how="left")
    df_today_filtered["Has_PR"] = df_today_filtered["Open_PR"].fillna(0).astype(int)
    df_today_filtered.drop(columns=["Open_PR"], inplace=True, errors="ignore")
    
    logger.info("✅ PR status integration completed")
except Exception as e:
    log_exception(logger, "Error during PR status integration")
    raise

# ================================================================
# 9️⃣ Final Notification Table
# ================================================================
try:
    logger.info("📊 Creating final notification table")
    
    def build_final(df_changes, df_today_snapshot):
        required_cols = [
            "Plant",
            "Order",
            "Material",
            "Work_Order_Priority_Old",
            "Work_Order_Priority_New",
            "Priority_Change_Type",
            "Date",
            "Equipment_Criticality",
            "Has_PR",
            "Different_Qty",
            "Required_Qty",
            "Removed_Qty"
        ]

        # No-change case
        if df_changes is None or df_changes.empty:
            base = df_today_snapshot.copy()
            if base.empty:
                return pd.DataFrame(columns=required_cols)

            base["Work_Order_Priority_Old"] = base["Work_Order_Priority"]
            base["Work_Order_Priority_New"] = base["Work_Order_Priority"]
            base["Priority_Change_Type"] = "No Change"
            base["Date"] = date.today()
            base = base.rename(columns={"Final_Criticality": "Equipment_Criticality"})

            for c in required_cols:
                if c not in base.columns:
                    base[c] = None

            base["Has_PR"] = base["Has_PR"].fillna(0).astype(int)
            return base[required_cols].drop_duplicates().reset_index(drop=True)

        # Changed case
        out = df_changes.copy()

        if "Final_Criticality" in out.columns:
            out = out.rename(columns={"Final_Criticality": "Equipment_Criticality"})

        for c in required_cols:
            if c not in out.columns:
                out[c] = None

        out["Date"] = pd.to_datetime(out["Date"]).dt.date
        out["Has_PR"] = out["Has_PR"].fillna(0).astype(int)

        return out[required_cols].reset_index(drop=True)

    df_notifications = build_final(df_changed, df_today_filtered)
    df_info(logger, df_notifications, "Work_Order_Notifications")
    
    logger.info("✅ Notification table created")
    
    # Preview notifications
    logger.info("\n--- Preview Notifications (first 10 rows) ---")
    if not df_notifications.empty:
        logger.info(f"Rows (notifications): {len(df_notifications)}")
        logger.info(f"Sample data:\n{df_notifications.head(10).to_string()}")
    else:
        logger.info("No notifications to display")
        
except Exception as e:
    log_exception(logger, "Error creating notification table")
    raise

# ================================================================
# 🔟 Upload to BigQuery with Enhanced Logging
# ================================================================
try:
    logger.info("⬆️ Uploading to BigQuery with enhanced logging")
    
    def upload_with_safe_mode(df: pd.DataFrame, table_ref: str, overwrite_if_exists: bool = True):
        try:
            client.get_table(table_ref)
            table_exists = True
            logger.info(f"Table `{table_ref}` exists → Overwriting")
        except Exception:
            table_exists = False
            logger.info(f"Table will be created: {table_ref}")

        write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if (table_exists and overwrite_if_exists) else bigquery.WriteDisposition.WRITE_EMPTY
        job_config = bigquery.LoadJobConfig(write_disposition=write_mode, autodetect=True)

        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()
        
        # Use enhanced upload logging format
        table_name = table_ref.split('.')[-1]  # Extract table name from full reference
        log_table_upload(logger, df, table_name, "upload")
        logger.info(f"✅ Uploaded `{table_name}` successfully")

    # Upload backup and notifications
    upload_with_safe_mode(df_today_filtered, BACKUP_TABLE, overwrite_if_exists=True)
    upload_with_safe_mode(df_notifications, OUTPUT_TABLE, overwrite_if_exists=True)
    
    logger.info("✅ All data uploaded successfully")
except Exception as e:
    log_exception(logger, "Failed to upload data to BigQuery")
    raise

# ================================================================
# 🎉 Completion
# ================================================================
logger.info("🎉 Work orders processing completed successfully!")
