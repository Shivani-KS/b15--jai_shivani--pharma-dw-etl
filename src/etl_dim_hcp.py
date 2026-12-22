
###############################################################################
# Script Name: etl_dim_hcp.py
# Objective: Loads Day 1 and Day 2 HCP records and implements SCD Type 2.
# Created by: Jai Shivani
# Modified date: 2026-12-22
# Comments: Combines baseline and incremental HCP ingestion.
#           Uses centralised logging configured in main.py.
###############################################################################

import pandas as pd
import logging

from pathlib import Path
from datetime import datetime

from src.db_connector import create_connection
from src.cleaning import clean_hcp_dataframe


# ==========================================
# PROJECT PATHS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

DAY1_FILE = BASE_DIR / "data" / "source" / "src_hcp_master_day1.csv"
DAY2_FILE = BASE_DIR / "data" / "source" / "src_hcp_master_day2.csv"


# ==========================================
# CENTRAL LOGGING
# ==========================================

logger = logging.getLogger(__name__)


def log_step(step_number, description, status):
    """
    Logs numbered ETL step status.
    Logging configuration is inherited from main.py.
    """

    message = (
        f"STEP {step_number}: "
        f"{description} - {status}"
    )

    if status == "FAILED":
        logger.error(message)
    else:
        logger.info(message)


# ==========================================
# INSERT HCP RECORD
# ==========================================

def insert_hcp_record(cursor, row, effective_start):

    insert_query = """
        INSERT INTO Dim_HCP (
            hcp_id,
            npi,
            full_name,
            specialty,
            clinic_city,
            territory_code,
            tier,
            email,
            eff_start_date,
            eff_end_date,
            is_current,
            created_date,
            modified_date
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s
        )
    """

    cursor.execute(
        insert_query,
        (
            row["hcp_id"],
            row["npi"],
            row["full_name"],
            row["specialty"],
            row["clinic_city"],
            row["territory_code"],
            row["tier"],
            row["email"],
            effective_start,
            datetime(9999, 12, 31, 23, 59, 59),
            True,
            row["created_date"].to_pydatetime(),
            row["modified_date"].to_pydatetime()
        )
    )


# ==========================================
# DAY 1 BASELINE LOAD
# ==========================================

def load_day1(cursor):

    logger.info("=" * 65)
    logger.info("DAY 1 HCP BASELINE LOAD STARTED")
    logger.info("=" * 65)

    # STEP 1: Check source file

    log_step(1, "CHECKING DAY 1 SOURCE FILE", "STARTED")

    if not DAY1_FILE.exists():
        log_step(1, "CHECKING DAY 1 SOURCE FILE", "FAILED")
        raise FileNotFoundError(
            f"Day 1 source file not found: {DAY1_FILE}"
        )

    logger.info("Day 1 source file: %s", DAY1_FILE)

    log_step(1, "CHECKING DAY 1 SOURCE FILE", "COMPLETED")

    # STEP 2: Read source data

    log_step(2, "READING DAY 1 SOURCE DATA", "STARTED")

    raw_df = pd.read_csv(DAY1_FILE)

    logger.info("Day 1 source records read: %s", len(raw_df))

    if raw_df.empty:
        log_step(2, "READING DAY 1 SOURCE DATA", "FAILED")
        raise ValueError("Day 1 source file contains no records.")

    log_step(2, "READING DAY 1 SOURCE DATA", "COMPLETED")

    # STEP 3: Stage raw data

    log_step(3, "STAGING DAY 1 SOURCE DATA", "STARTED")

    staging_df = raw_df.copy()

    logger.info("Day 1 staging records: %s", len(staging_df))

    log_step(3, "STAGING DAY 1 SOURCE DATA", "COMPLETED")

    # STEP 4: Clean and deduplicate data

    log_step(4, "CLEANING AND DEDUPLICATING DAY 1 DATA", "STARTED")

    clean_df = clean_hcp_dataframe(staging_df)

    logger.info("Day 1 records after cleansing: %s", len(clean_df))
    logger.info(
        "Day 1 duplicate/invalid records removed: %s",
        len(raw_df) - len(clean_df)
    )

    log_step(4, "CLEANING AND DEDUPLICATING DAY 1 DATA", "COMPLETED")

    # STEP 5: Check baseline availability

    log_step(5, "CHECKING EXISTING HCP BASELINE RECORDS", "STARTED")

    cursor.execute("""
        SELECT COUNT(*)
        FROM Dim_HCP
        WHERE hcp_id <> 'UNKNOWN'
    """)

    existing_count = cursor.fetchone()[0]

    logger.info("Existing non-unknown HCP records: %s", existing_count)

    log_step(5, "CHECKING EXISTING HCP BASELINE RECORDS", "COMPLETED")

    if existing_count > 0:

        logger.info(
            "Day 1 baseline already exists. "
            "Skipping baseline insertion."
        )

        logger.info("DAY 1 BASELINE LOAD SKIPPED")

        print("Day 1 baseline already loaded. Skipping insertion.")

        return False

    # STEP 6: Insert baseline records

    log_step(6, "INSERTING DAY 1 HCP RECORDS", "STARTED")

    insert_count = 0

    for _, row in clean_df.iterrows():

        insert_hcp_record(
            cursor,
            row,
            row["created_date"].to_pydatetime()
        )

        insert_count += 1

    logger.info("Day 1 HCP records inserted: %s", insert_count)

    log_step(6, "INSERTING DAY 1 HCP RECORDS", "COMPLETED")

    # STEP 7: Calculate watermarks

    log_step(7, "CALCULATING DAY 1 WATERMARKS", "STARTED")

    max_created = clean_df["created_date"].max().to_pydatetime()
    max_modified = clean_df["modified_date"].max().to_pydatetime()

    logger.info("Day 1 maximum created date: %s", max_created)
    logger.info("Day 1 maximum modified date: %s", max_modified)

    log_step(7, "CALCULATING DAY 1 WATERMARKS", "COMPLETED")

    # STEP 8: Update control table

    log_step(8, "UPDATING DAY 1 CONTROL TABLE WATERMARKS", "STARTED")

    cursor.execute("""
        UPDATE control_table
        SET
            max_created_date = %s,
            max_modified_date = %s
        WHERE table_id = 'Dim_HCP'
    """, (max_created, max_modified))

    if cursor.rowcount == 0:
        raise RuntimeError(
            "Dim_HCP watermark record not found."
        )

    logger.info("Day 1 control table watermarks updated.")

    log_step(8, "UPDATING DAY 1 CONTROL TABLE WATERMARKS", "COMPLETED")

    # Summary

    logger.info("DAY 1 BASELINE SUMMARY")
    logger.info("Source records: %s", len(raw_df))
    logger.info("Cleaned unique records: %s", len(clean_df))
    logger.info("Inserted records: %s", insert_count)

    print("\nDAY 1 BASELINE LOAD")
    print("Source records:", len(raw_df))
    print("Unique HCP records:", len(clean_df))
    print("Records inserted:", insert_count)

    logger.info("DAY 1 BASELINE LOAD COMPLETED SUCCESSFULLY")

    return True


# ==========================================
# DAY 2 INCREMENTAL LOAD
# ==========================================

def load_day2(cursor):

    logger.info("=" * 65)
    logger.info("DAY 2 HCP INCREMENTAL LOAD STARTED")
    logger.info("=" * 65)

    # STEP 9: Check source file

    log_step(9, "CHECKING DAY 2 SOURCE FILE", "STARTED")

    if not DAY2_FILE.exists():
        log_step(9, "CHECKING DAY 2 SOURCE FILE", "FAILED")
        raise FileNotFoundError(
            f"Day 2 source file not found: {DAY2_FILE}"
        )

    logger.info("Day 2 source file: %s", DAY2_FILE)

    log_step(9, "CHECKING DAY 2 SOURCE FILE", "COMPLETED")

    # STEP 10: Read source data

    log_step(10, "READING DAY 2 SOURCE DATA", "STARTED")

    raw_df = pd.read_csv(DAY2_FILE)

    logger.info("Day 2 source records read: %s", len(raw_df))

    if raw_df.empty:
        log_step(10, "READING DAY 2 SOURCE DATA", "FAILED")
        raise ValueError("Day 2 source file contains no records.")

    log_step(10, "READING DAY 2 SOURCE DATA", "COMPLETED")

    # STEP 11: Convert date columns

    log_step(11, "CONVERTING DAY 2 DATE COLUMNS", "STARTED")

    required_date_columns = ["created_date", "modified_date"]

    for column in required_date_columns:
        if column not in raw_df.columns:
            raise ValueError(f"Missing required column: {column}")

    raw_df["created_date"] = pd.to_datetime(
        raw_df["created_date"],
        errors="coerce"
    )

    raw_df["modified_date"] = pd.to_datetime(
        raw_df["modified_date"],
        errors="coerce"
    )

    invalid_date_count = raw_df[
        raw_df[required_date_columns].isna().any(axis=1)
    ].shape[0]

    raw_df = raw_df.dropna(
        subset=required_date_columns
    )

    logger.info("Records with invalid dates removed: %s", invalid_date_count)
    logger.info("Valid Day 2 records: %s", len(raw_df))

    log_step(11, "CONVERTING DAY 2 DATE COLUMNS", "COMPLETED")

    # STEP 12: Retrieve previous watermarks

    log_step(12, "RETRIEVING PREVIOUS CONTROL TABLE WATERMARKS", "STARTED")

    cursor.execute("""
        SELECT max_created_date, max_modified_date
        FROM control_table
        WHERE table_id = 'Dim_HCP'
        FOR UPDATE
    """)

    watermark = cursor.fetchone()

    if watermark is None:
        raise RuntimeError("Dim_HCP watermark record not found.")

    max_created_date = watermark[0]
    max_modified_date = watermark[1]

    logger.info("Previous created watermark: %s", max_created_date)
    logger.info("Previous modified watermark: %s", max_modified_date)

    log_step(12, "RETRIEVING PREVIOUS CONTROL TABLE WATERMARKS", "COMPLETED")

    # STEP 13: Identify incremental records

    log_step(13, "IDENTIFYING INCREMENTAL DAY 2 RECORDS", "STARTED")

    delta_df = raw_df[
        (
            raw_df["created_date"] > pd.Timestamp(max_created_date)
        )
        |
        (
            raw_df["modified_date"] > pd.Timestamp(max_modified_date)
        )
    ].copy()

    logger.info("Incremental delta records identified: %s", len(delta_df))

    log_step(13, "IDENTIFYING INCREMENTAL DAY 2 RECORDS", "COMPLETED")

    print("\nDAY 2 INCREMENTAL PROCESSING")
    print("Source records:", len(raw_df))
    print("Delta records:", len(delta_df))

    if delta_df.empty:

        logger.info("No new incremental records found.")
        logger.info("DAY 2 INCREMENTAL LOAD COMPLETED - NO DELTA")

        print("No new records to process.")

        return

    # STEP 14: Clean incremental records

    log_step(14, "CLEANING INCREMENTAL DAY 2 RECORDS", "STARTED")

    clean_df = clean_hcp_dataframe(delta_df.copy())

    logger.info("Cleaned delta records: %s", len(clean_df))

    log_step(14, "CLEANING INCREMENTAL DAY 2 RECORDS", "COMPLETED")

    # STEP 15: Configure SCD Type 2

    log_step(15, "PREPARING SCD TYPE 2 CONFIGURATION", "STARTED")

    tracked_columns = [
        "territory_code",
        "tier",
        "specialty",
        "clinic_city"
    ]

    effective_change_date = datetime(2026, 12, 6, 0, 0, 0)
    old_version_end = datetime(2026, 12, 5, 23, 59, 59)

    logger.info("SCD2 tracked columns: %s", tracked_columns)
    logger.info("New version effective date: %s", effective_change_date)
    logger.info("Old version end date: %s", old_version_end)

    log_step(15, "PREPARING SCD TYPE 2 CONFIGURATION", "COMPLETED")

    # STEP 16: Process incremental HCP records

    log_step(16, "PROCESSING INCREMENTAL HCP RECORDS", "STARTED")

    scd2_updated = 0
    new_hcps = 0
    unchanged = 0

    for _, row in clean_df.iterrows():

        hcp_id = row["hcp_id"]

        logger.info("Processing HCP ID: %s", hcp_id)

        cursor.execute("""
            SELECT
                hcp_sk,
                territory_code,
                tier,
                specialty,
                clinic_city
            FROM Dim_HCP
            WHERE hcp_id = %s
              AND is_current = TRUE
            FOR UPDATE
        """, (hcp_id,))

        existing = cursor.fetchone()

        # New HCP

        if existing is None:

            cursor.execute("""
                SELECT COUNT(*)
                FROM Dim_HCP
                WHERE hcp_id = %s
            """, (hcp_id,))

            existing_history = cursor.fetchone()[0]

            if existing_history > 0:
                raise RuntimeError(
                    f"No active HCP version found for {hcp_id}"
                )

            insert_hcp_record(
                cursor,
                row,
                row["created_date"].to_pydatetime()
            )

            new_hcps += 1

            logger.info("New HCP inserted: %s", hcp_id)

        else:

            old_values = {
                "territory_code": existing[1],
                "tier": existing[2],
                "specialty": existing[3],
                "clinic_city": existing[4]
            }

            changed = any(
                str(old_values[column]) != str(row[column])
                for column in tracked_columns
            )

            if changed:

                # Expire previous version

                cursor.execute("""
                    UPDATE Dim_HCP
                    SET
                        is_current = FALSE,
                        eff_end_date = %s
                    WHERE hcp_sk = %s
                      AND is_current = TRUE
                """, (old_version_end, existing[0]))

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        f"Failed to expire previous version of {hcp_id}"
                    )

                logger.info("Previous HCP version expired: %s", hcp_id)

                # Insert new SCD Type 2 version

                insert_hcp_record(
                    cursor,
                    row,
                    effective_change_date
                )

                scd2_updated += 1

                logger.info("New SCD Type 2 version inserted: %s", hcp_id)

            else:

                unchanged += 1

                logger.info("Unchanged HCP skipped: %s", hcp_id)

    logger.info("SCD2 updated HCPs: %s", scd2_updated)
    logger.info("New HCPs inserted: %s", new_hcps)
    logger.info("Unchanged HCPs skipped: %s", unchanged)

    log_step(16, "PROCESSING INCREMENTAL HCP RECORDS", "COMPLETED")

    # STEP 17: Calculate Day 2 watermarks

    log_step(17, "CALCULATING DAY 2 WATERMARKS", "STARTED")

    batch_max_created = raw_df["created_date"].max().to_pydatetime()
    batch_max_modified = raw_df["modified_date"].max().to_pydatetime()

    logger.info("Day 2 maximum created date: %s", batch_max_created)
    logger.info("Day 2 maximum modified date: %s", batch_max_modified)

    log_step(17, "CALCULATING DAY 2 WATERMARKS", "COMPLETED")

    # STEP 18: Update control table

    log_step(18, "UPDATING DAY 2 CONTROL TABLE WATERMARKS", "STARTED")

    cursor.execute("""
        UPDATE control_table
        SET
            max_created_date = GREATEST(max_created_date, %s),
            max_modified_date = GREATEST(max_modified_date, %s)
        WHERE table_id = 'Dim_HCP'
    """, (batch_max_created, batch_max_modified))

    if cursor.rowcount == 0:
        raise RuntimeError("Failed to update Dim_HCP watermarks.")

    logger.info("Day 2 control table watermarks updated.")

    log_step(18, "UPDATING DAY 2 CONTROL TABLE WATERMARKS", "COMPLETED")

    # Summary

    logger.info("DAY 2 INCREMENTAL LOAD SUMMARY")
    logger.info("SCD2 updated records: %s", scd2_updated)
    logger.info("New HCP records: %s", new_hcps)
    logger.info("Unchanged records: %s", unchanged)
    logger.info("Total new dimension rows: %s", scd2_updated + new_hcps)

    print("\nDAY 2 LOAD SUMMARY")
    print("SCD Type 2 records updated:", scd2_updated)
    print("New HCPs inserted:", new_hcps)
    print("Unchanged records skipped:", unchanged)
    print("Total new dimension rows:", scd2_updated + new_hcps)

    logger.info("DAY 2 INCREMENTAL LOAD COMPLETED SUCCESSFULLY")


# ==========================================
# MAIN HCP ETL EXECUTION
# ==========================================

def load_hcp_dimension():

    connection = None
    cursor = None

    logger.info("=" * 65)
    logger.info("COMPLETE HCP ETL PIPELINE STARTED")
    logger.info("=" * 65)

    try:

        # STEP 19: Establish database connection

        log_step(19, "CONNECTING TO MYSQL DATABASE", "STARTED")

        connection = create_connection()

        if connection is None:
            raise ConnectionError("MySQL connection could not be established.")

        connection.start_transaction()
        cursor = connection.cursor()

        logger.info("MySQL database connection established.")
        logger.info("Database transaction started.")

        log_step(19, "CONNECTING TO MYSQL DATABASE", "COMPLETED")

        # STEP 20: Execute Day 1 baseline load

        log_step(20, "EXECUTING DAY 1 BASELINE LOAD", "STARTED")

        load_day1(cursor)

        log_step(20, "EXECUTING DAY 1 BASELINE LOAD", "COMPLETED")

        # STEP 21: Execute Day 2 incremental load

        log_step(21, "EXECUTING DAY 2 INCREMENTAL LOAD", "STARTED")

        load_day2(cursor)

        log_step(21, "EXECUTING DAY 2 INCREMENTAL LOAD", "COMPLETED")

        # STEP 22: Commit transaction

        log_step(22, "COMMITTING HCP ETL TRANSACTION", "STARTED")

        connection.commit()

        logger.info("HCP baseline and incremental changes committed.")

        log_step(22, "COMMITTING HCP ETL TRANSACTION", "COMPLETED")

        logger.info("COMPLETE HCP ETL PIPELINE SUCCESSFULLY COMPLETED")

        print("\nCOMPLETE HCP ETL PIPELINE SUCCESSFUL")

    except Exception as error:

        if connection and connection.is_connected():

            connection.rollback()

            logger.warning("HCP transaction rolled back.")

        logger.exception("COMPLETE HCP ETL PIPELINE FAILED")

        print("\nHCP ETL PIPELINE FAILED:", error)

        raise

    finally:

        # STEP 23: Close database resources

        log_step(23, "CLOSING DATABASE RESOURCES", "STARTED")

        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()

        logger.info("Database connection and cursor closed.")

        log_step(23, "CLOSING DATABASE RESOURCES", "COMPLETED")


# ==========================================
# SCRIPT EXECUTION
# ==========================================

if __name__ == "__main__":

    load_hcp_dimension()
