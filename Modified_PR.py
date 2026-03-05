#!/usr/bin/env python3
# ========================================================================
# 🔧 Modified PR Processing Script
# Enhanced version with EXACT original logic + comprehensive logging
# ========================================================================

import pandas as pd
import numpy as np
import re
from google.cloud import bigquery
from logger_setup_enhanced import get_logger, section, df_info, warn_dupes, log_table_upload, log_exception

# ========================================================================
# 0️⃣ CENTRALIZED LOGGING SETUP
# ========================================================================
logger = get_logger(__name__)
section(logger, "Modified PR Processing Started")

# ========================================================================
# 1️⃣ Import BigQuery Connections
# ========================================================================
try:
    from BQ_Connection_MRO_Validation import client
    from BQ_Connection_UITables import client as client_ui
    logger.info("✅ BigQuery clients import successful.")
except Exception as e:
    log_exception(logger, "Failed to import BigQuery clients")
    raise

# ========================================================================
# 2️⃣ Query Definitions
# ========================================================================
try:
    logger.info("📌 Preparing SQL queries...")

    q_MPR = "select * from `sgc-dev-mro.MRO_VALIDATION.Modified_PR`;"
    q_RA = "select * from `sgc-dev-mro.UI.recommendation_audit`;"
    q_M = "select * from `sgc-dev-mro.UI.Master_Table`;"
    q_WPMC = "select * from `sgc-dev-mro.MRO_VALIDATION.WP_Material_Code`;"

    logger.info("✅ SQL queries ready.")

except Exception as e:
    log_exception(logger, "Failed while defining SQL queries")
    raise

# ========================================================================
# 3️⃣ Load Data from BigQuery
# ========================================================================
try:
    logger.info("📥 Loading data from BigQuery...")

    df_MPR = client.query(q_MPR).to_dataframe()
    df_RA = client.query(q_RA).to_dataframe()
    df_M = client.query(q_M).to_dataframe()
    df_WPMC = client.query(q_WPMC).to_dataframe()

    df_info(logger, df_MPR, "Modified_PR")
    df_info(logger, df_RA, "recommendation_audit")
    df_info(logger, df_M, "Master_Table")
    df_info(logger, df_WPMC, "WP_Material_Code")

    logger.info("✅ All tables loaded successfully.")

except Exception as e:
    log_exception(logger, "Failed to load data from BigQuery")
    raise

# ========================================================================
# 4️⃣ Data Cleaning and Preparation (EXACT ORIGINAL LOGIC)
# ========================================================================
try:
    logger.info("🧹 Cleaning and preparing data...")

    # EXACT ORIGINAL LOGIC - including duplicate line
    df_M["material_number"] = df_M["material_number"].astype(str).str.lstrip("0")
    df_M["material_number"] = df_M["material_number"].astype(str).str.lstrip("0")  # Duplicate from original
    df_MPR["Material_Number"] = df_MPR["Material_Number"].astype(str).str.lstrip("0")

    # EXACT ORIGINAL LOGIC - column renaming
    df_M = df_M.rename(columns={"material_number": "Material_Number"})
    df_M = df_M.rename(columns={"planned_order_number": "po_number"})
    df_M = df_M.rename(columns={"plant": "Plant"})

    # EXACT ORIGINAL LOGIC - drop duplicates
    df_RA_dd = df_RA.drop_duplicates()
    df_M_dd = df_M.drop_duplicates()
    df_MPR_DD = df_MPR.drop_duplicates()
    df_WPMC_clean = df_WPMC.copy()

    # EXACT ORIGINAL LOGIC - column selection
    df_M_sel = df_M_dd.drop(columns=[
        "Y_1", "Y_2", "Y_3", "Total_Quantity", "WO_Covers_Supply", "WO_Meets_ROP", 
        "Update_MRP_Type", "Is_it_TAM_order", "calculated_planned_order_qty", 
        "Is_With_Suitable_Stock_Level", "Create_SLC", "Need_PR_After_SLC", "Final_PR_Quantity"
    ])

    logger.info(f"✅ Data cleaning complete. df_M_sel shape: {df_M_sel.shape}")

except Exception as e:
    log_exception(logger, "Error during data cleaning")
    raise

# ========================================================================
# 5️⃣ Merge Master Table with Recommendation Audit (EXACT ORIGINAL LOGIC)
# ========================================================================
try:
    logger.info("🔗 Merging Master Table with Recommendation Audit...")

    df_M_RA = pd.merge(df_M_sel, df_RA_dd, on=["po_number"], how="left")
    logger.info(f"✅ Master + RA merge complete: {df_M_RA.shape}")

except Exception as e:
    log_exception(logger, "Error merging Master Table with Recommendation Audit")
    raise

# ========================================================================
# 6️⃣ Process Modified PR Data (EXACT ORIGINAL LOGIC)
# ========================================================================
try:
    logger.info("🔧 Processing Modified PR data...")

    # EXACT ORIGINAL LOGIC - column selection
    df_MPR_sel = df_MPR_DD[[
        'Item_Category', 'CDHDR_PR_number', 'CDPOS_ChangeNumber', 'CDPOS_OldValue', 
        'CDPOS_NewValue', 'Material_Number', 'Plant', 'Client', 'USERNAME', 
        'CHANGE_DATE', 'CHANGE_DETAILS'
    ]]

    # EXACT ORIGINAL LOGIC - filter rows
    filtered_df = df_MPR_sel[df_MPR_sel["Item_Category"] == "Material"]
    logger.info(f"✅ Filtered Material records: {filtered_df.shape}")

    # EXACT ORIGINAL LOGIC - expand field changes
    expanded_rows = []
    for _, row in filtered_df.iterrows():
        changes = re.findall(r'Field\s+"([^"]+)"\s+changed\s+from\s+"([^"]*)"\s+to\s+"([^"]*)"', row['CHANGE_DETAILS'])
        for field, old_val, new_val in changes:
            expanded_rows.append({
                'Material_Number': row['Material_Number'],
                'Plant': row['Plant'],
                'CDPOS_ChangeNumber': row['CDPOS_ChangeNumber'],
                'Item_Category': row['Item_Category'], 
                'PR_number': row['CDHDR_PR_number'],
                'Client': row['Client'],
                'USERNAME': row['USERNAME'],
                'CHANGE_DATE': row['CHANGE_DATE'],
                'Field_Name': field.strip().title().replace(' ', '_'),
                'Old_Value': old_val.strip(),
                'New_Value': new_val.strip()
            })

    expanded_df = pd.DataFrame(expanded_rows)
    logger.info(f"✅ Expanded field changes: {expanded_df.shape}")

    # EXACT ORIGINAL LOGIC - pivot fields into columns
    pivot_df = expanded_df.pivot_table(
        index=['Item_Category', 'PR_number', 'Material_Number', 'Plant', 'CDPOS_ChangeNumber', 'Client', 'USERNAME', 'CHANGE_DATE'],
        columns='Field_Name',
        values=['Old_Value', 'New_Value'],
        aggfunc='first'
    ).reset_index()

    # EXACT ORIGINAL LOGIC - flatten multi-index column names
    pivot_df.columns = [
        f"{col[1]}_{col[0].split('_')[0].capitalize()}" if col[1] else col[0]
        for col in pivot_df.columns
    ]

    # EXACT ORIGINAL LOGIC - rename columns
    rename_map = {
        'Purchase_Order_Old': 'Purchase_Order_Old',
        'Purchase_Order_New': 'Purchase_Order_New',
        'Purchase_Order_Date_Old': 'Purchase_Order_Date_Old',
        'Purchase_Order_Date_New': 'Purchase_Order_Date_New',
        'Purchase_Order_Item_Old': 'Purchase_Order_Item_Old',
        'Purchase_Order_Item_New': 'Purchase_Order_Item_New',
        'Quantity_Ordered_Old': 'Quantity_Ordered_Old',
        'Quantity_Ordered_New': 'Quantity_Ordered_New'
    }
    pivot_df = pivot_df.rename(columns=rename_map)

    logger.info(f"✅ Pivot processing complete: {pivot_df.shape}")

except Exception as e:
    log_exception(logger, "Error processing Modified PR data")
    raise

# ========================================================================
# 7️⃣ Material Code Integration (Old→New Material Mapping)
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
                "Material_Number": "Original Material Number",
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
        # Ensure both columns are strings before filling
        df["New Material Number"] = df["New Material Number"].astype(str).replace(["", "nan", "None", "null"], pd.NA)
        df["Original Material Number"] = df["Original Material Number"].astype(str)
        df["Material Number"] = df["New Material Number"].fillna(df["Original Material Number"])

        # Step 6: Create new Plant column
        df["Plant"] = df["Plant code"].fillna(df["Original Plant"])

        # Step 7: Drop intermediate columns
        df.drop(columns=["New Material Number", "Plant code"], inplace=True)

        return df

    # Apply mapping to Modified PR data
    df_MPR_DD = apply_old_new_material_mapping(df_MPR_DD, df_WPMC_clean)
    
    # Rename columns back to original names
    df_MPR_DD.drop(columns=["Material Number", "Plant"], inplace=True)
    df_MPR_DD.rename(columns={"Original Material Number": "Material_Number", "Original Plant": "Plant"}, inplace=True)
    
    logger.info("✅ Material code mapping completed for Modified PR data")

except Exception as e:
    log_exception(logger, "Error during material code mapping")
    raise

# ========================================================================
# 7️⃣ Data Type Conversion and Merging (NEW DATA FLOW)
# ========================================================================
try:
    logger.info("🔄 Converting data types and merging...")

    # NEW DATA FLOW - convert join keys
    df_M_RA["Plant"] = df_M_RA["Plant"].astype(str).str.strip()
    pivot_df["Plant"] = pivot_df["Plant"].astype(str).str.strip()

    # NEW DATA FLOW - handle NaT/NaN/None replacement in pivot_df
    for col in pivot_df.columns:
        # Handle datetime columns (including timezone-aware)
        if pd.api.types.is_datetime64_any_dtype(pivot_df[col]):
            pivot_df[col] = pivot_df[col].astype("object").where(pivot_df[col].notna(), "0000-00-00")
        # Handle numeric columns
        elif pd.api.types.is_numeric_dtype(pivot_df[col]):
            pivot_df[col] = pivot_df[col].fillna(0)
        # Handle text/object columns
        else:
            pivot_df[col] = pivot_df[col].fillna("null")

    # NEW DATA FLOW - convert date columns
    pivot_df['Purchase_Order_Date_New'] = pd.to_datetime(pivot_df['Purchase_Order_Date_New'], errors='coerce')
    pivot_df['Purchase_Order_Date_Old'] = pd.to_datetime(pivot_df['Purchase_Order_Date_Old'], errors='coerce')

    # NEW DATA FLOW - merge datasets
    df_M_RA_MPR = pd.merge(df_M_RA, pivot_df, on=["Material_Number", "Plant"], how="left")
    logger.info(f"✅ Final merge complete: {df_M_RA_MPR.shape}")

except Exception as e:
    log_exception(logger, "Error during data type conversion and merging")
    raise

# ========================================================================
# 8️⃣ Conditional Processing (NEW DATA FLOW)
# ========================================================================
try:
    logger.info("📊 Applying conditional processing...")

    # NEW DATA FLOW - convert both date columns safely
    df_M_RA_MPR["date_of_Application_Executed"] = pd.to_datetime(
        df_M_RA_MPR["date_of_Application_Executed"], errors="coerce"
    )
    df_M_RA_MPR["Purchase_Order_Date_New"] = pd.to_datetime(
        df_M_RA_MPR["Purchase_Order_Date_New"], errors="coerce"
    )

    # NEW DATA FLOW - replace NaT with baseline date
    df_M_RA_MPR["date_of_Application_Executed"].fillna(pd.Timestamp("1900-01-01"), inplace=True)
    df_M_RA_MPR["Purchase_Order_Date_New"].fillna(pd.Timestamp("1900-01-01"), inplace=True)

    # NEW DATA FLOW - process action_timestamp column
    # Step 1: Convert column to string
    df_M_RA_MPR["action_timestamp"] = df_M_RA_MPR["action_timestamp"].astype(str)

    # Step 2: Replace invalid dates with NaN
    df_M_RA_MPR["action_timestamp"] = df_M_RA_MPR["action_timestamp"].replace(
        ["0000-00-00", "0000-00-00 00:00:00", "0", "00/00/0000", ""],
        pd.NA
    )

    # Step 3: Convert to datetime with errors='coerce'
    df_M_RA_MPR["action_timestamp"] = pd.to_datetime(
        df_M_RA_MPR["action_timestamp"],
        errors="coerce"
    )

    # Step 4: Make timezone-naive
    df_M_RA_MPR["action_timestamp"] = df_M_RA_MPR["action_timestamp"].dt.tz_localize(None)

    # NEW DATA FLOW - process Purchase_Order_Date_New
    df_M_RA_MPR["Purchase_Order_Date_New"] = pd.to_datetime(df_M_RA_MPR["Purchase_Order_Date_New"]).dt.tz_localize(None)

    # NEW DATA FLOW - replace NaT in date columns with '0000-00-00'
    for col in df_M_RA_MPR.columns:
        if pd.api.types.is_datetime64_any_dtype(df_M_RA_MPR[col]):
            df_M_RA_MPR[col] = df_M_RA_MPR[col].astype("object").where(df_M_RA_MPR[col].notna(), "0000-00-00")

    # NEW DATA FLOW - safely fill NaNs: skip boolean columns
    for col in df_M_RA_MPR.columns:
        if pd.api.types.is_bool_dtype(df_M_RA_MPR[col]):
            # Leave boolean columns as they are
            continue
        elif pd.api.types.is_numeric_dtype(df_M_RA_MPR[col]):
            df_M_RA_MPR[col] = df_M_RA_MPR[col].fillna(0)
        elif df_M_RA_MPR[col].dtype == "object":
            df_M_RA_MPR[col] = df_M_RA_MPR[col].fillna("null")

    # NEW DATA FLOW - additional processing for action_timestamp
    df_M_RA_MPR["action_timestamp"] = (
        df_M_RA_MPR["action_timestamp"].astype(str)
        .replace(["0000-00-00", "0000-00-00 00:00:00", "", "0"], pd.NA)
    )

    df_M_RA_MPR["action_timestamp"] = pd.to_datetime(
        df_M_RA_MPR["action_timestamp"], errors="coerce"
    )

    # NEW DATA FLOW - additional processing for Purchase_Order_Date_New
    df_M_RA_MPR["Purchase_Order_Date_New"] = (
        df_M_RA_MPR["Purchase_Order_Date_New"].astype(str)
        .replace(["0000-00-00", "0000-00-00 00:00:00", "", "0"], pd.NA)
    )

    df_M_RA_MPR["Purchase_Order_Date_New"] = pd.to_datetime(
        df_M_RA_MPR["Purchase_Order_Date_New"], errors="coerce"
    )

    df_M_RA_MPR["action_timestamp"] = df_M_RA_MPR["action_timestamp"].fillna(pd.Timestamp("1900-01-01"))

    df_M_RA_MPR["Purchase_Order_Date_New"] = df_M_RA_MPR["Purchase_Order_Date_New"].dt.tz_localize(None)

    # NEW DATA FLOW - identify condition
    condition = (
        (df_M_RA_MPR["action"] == "Approved") &
        (df_M_RA_MPR["action_timestamp"] <= df_M_RA_MPR["Purchase_Order_Date_New"])
    )

    # NEW DATA FLOW - columns to nullify when condition is False
    cols_to_null = [
        'Item_Category', 'PR_number', 'CDPOS_ChangeNumber',
        'Client', 'USERNAME', 'CHANGE_DATE', 'Net_Order_Value_New', 'Purchase_Order_New',
        'Purchase_Order_Date_New', 'Purchase_Order_Item_New', 'Quantity_Ordered_New',
        'Valuation_Price_New', 'Net_Order_Value_Old', 'Purchase_Order_Old',
        'Purchase_Order_Date_Old', 'Purchase_Order_Item_Old',
        'Quantity_Ordered_Old', 'Valuation_Price_Old'
    ]

    # NEW DATA FLOW - nullify where condition is False
    df_M_RA_MPR.loc[~condition, cols_to_null] = np.nan

    # NEW DATA FLOW - create flag
    df_M_RA_MPR["Condition_Matched"] = condition

    logger.info("✅ Conditional processing complete.")

except Exception as e:
    log_exception(logger, "Error during conditional processing")
    raise


# ========================================================================
# 🔟 Data Type Fixes for BigQuery (NEW DATA FLOW)
# ========================================================================
try:
    logger.info("🔧 Fixing data types for BigQuery...")

    # NEW DATA FLOW - check for Timestamp objects
    for col in df_M_RA_MPR.columns:
        types = df_M_RA_MPR[col].apply(lambda x: type(x).__name__).value_counts()
        if 'Timestamp' in types.index:
            logger.warning(f"⚠️ Column '{col}' contains Timestamp objects: {types.to_dict()}")

    # NEW DATA FLOW - convert both date columns to datetime
    df_M_RA_MPR['Purchase_Order_Date_New'] = pd.to_datetime(df_M_RA_MPR['Purchase_Order_Date_New'], errors='coerce')
    df_M_RA_MPR['Purchase_Order_Date_Old'] = pd.to_datetime(df_M_RA_MPR['Purchase_Order_Date_Old'], errors='coerce')

    # NEW DATA FLOW - replace <NA>/NaN with False, then apply
    df_M_RA_MPR['Is_Critical'] = df_M_RA_MPR['Is_Critical'].fillna(False)

    # NEW DATA FLOW - categorize function
    def categorize(row):
        consumable = "Consumable" if row['Is_Consumable'] else "Non-Consumable"
        replenish = "Replenishable" if row['Is_Replenishable'] else "Non-Replenishable"
        criticality = "Critical" if row['Is_Critical'] else "Non-Critical"
        return f"{consumable} - {replenish} - {criticality}"

    df_M_RA_MPR['Category'] = df_M_RA_MPR.apply(categorize, axis=1)

    # NEW DATA FLOW - convert Timestamp-containing columns to consistent string format
    cols_to_fix = [
        'date_of_Application_Executed',
        'action_timestamp',
        'CHANGE_DATE',
        'Purchase_Order_Date_New'
    ]

    for col in cols_to_fix:
        # Convert to datetime first, then format as string for BigQuery
        df_M_RA_MPR[col] = pd.to_datetime(df_M_RA_MPR[col], errors='coerce').dt.strftime('%Y-%m-%d %H:%M:%S')

    logger.info("✅ Data type fixes complete.")

except Exception as e:
    log_exception(logger, "Error during data type fixes")
    raise

# ========================================================================
# 1️⃣1️⃣ Upload to BigQuery with Enhanced Logging
# ========================================================================
try:
    logger.info("📤 Uploading to BigQuery with enhanced logging...")

    # Define tables and corresponding DataFrames
    tables_to_push = [
        {"dataset_id": "PBI_IntermediateLayer_Validation", "table_id": "Consolidated_Modified_PR", "df": pivot_df},
        {"dataset_id": "PBI_IntermediateLayer_Validation", "table_id": "Modified_PR", "df": df_M_RA_MPR}
    ]

    for tbl in tables_to_push:
        dataset_id = tbl["dataset_id"]
        table_id = tbl["table_id"]
        df = tbl["df"]
        table_ref = f"{client.project}.{dataset_id}.{table_id}"

        try:
            # Check if table exists
            try:
                client.get_table(table_ref)
                table_exists = True
                logger.info(f"Table `{table_id}` exists → Overwriting")
            except Exception:
                table_exists = False
                logger.info(f"Table will be created: {table_id}")

            # Set write mode
            write_mode = bigquery.WriteDisposition.WRITE_TRUNCATE if table_exists else bigquery.WriteDisposition.WRITE_EMPTY

            # Configure job
            job_config = bigquery.LoadJobConfig(
                write_disposition=write_mode,
                autodetect=True
            )

            # Load DataFrame
            job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
            job.result()

            # Use enhanced upload logging format
            log_table_upload(logger, df, table_id, "upload")
            logger.info(f"✅ Uploaded `{table_id}` successfully")

        except Exception as e:
            log_exception(logger, f"FAILED uploading `{table_id}`")
            raise

    logger.info("🎉 All uploads completed successfully!")

except Exception as e:
    log_exception(logger, "Failed to upload to BigQuery")
