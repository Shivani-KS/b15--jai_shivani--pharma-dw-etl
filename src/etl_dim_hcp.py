
###############################################################################
# Script Name: etl_dim_hcp.py
# Objective: Loads Day 1 and Day 2 HCP records and implements SCD Type 2.
# Created by: Jaibalaji
# Created date: 2026-12-19
# Modified date: 2026-12-21
# Comments: Combines baseline and incremental HCP ingestion in one script.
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

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)


# ==========================================
# LOGGING CONFIGURATION
# ==========================================

logging.basicConfig(
    filename=LOG_DIR / "hcp_ingestion.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    force=True
)

logger = logging.getLogger(__name__)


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

    logger.info("DAY 1 BASELINE LOAD STARTED")

    if not DAY1_FILE.exists():
        raise FileNotFoundError(f"Day 1 file not found: {DAY1_FILE}")

    raw_df = pd.read_csv(DAY1_FILE)

    logger.info("Day 1 source records: %s", len(raw_df))

    clean_df = clean_hcp_dataframe(raw_df.copy())

    logger.info("Day 1 cleaned unique records: %s", len(clean_df))

    # Check whether baseline records already exist
    cursor.execute("""
        SELECT COUNT(*)
        FROM Dim_HCP
        WHERE hcp_id <> 'UNKNOWN'
    """)

    existing_count = cursor.fetchone()[0]

    if existing_count > 0:
        logger.info("Day 1 baseline already exists. Skipping baseline insertion.")
        print("Day 1 baseline already loaded. Skipping insertion.")
        return False

    insert_count = 0

    for _, row in clean_df.iterrows():

        insert_hcp_record(
            cursor,
            row,
            row["created_date"].to_pydatetime()
        )

        insert_count += 1

    # Update initial watermarks
    max_created = clean_df["created_date"].max().to_pydatetime()
    max_modified = clean_df["modified_date"].max().to_pydatetime()

    cursor.execute("""
        UPDATE control_table
        SET
            max_created_date = %s,
            max_modified_date = %s
        WHERE table_id = 'Dim_HCP'
    """, (max_created, max_modified))

    if cursor.rowcount == 0:
        raise RuntimeError("Dim_HCP watermark record not found.")

    logger.info("Day 1 records inserted: %s", insert_count)

    print("\nDAY 1 BASELINE LOAD")
    print("Source records:", len(raw_df))
    print("Unique HCP records:", len(clean_df))
    print("Records inserted:", insert_count)

    return True


# ==========================================
# DAY 2 INCREMENTAL LOAD
# ==========================================

def load_day2(cursor):

    logger.info("DAY 2 INCREMENTAL LOAD STARTED")

    if not DAY2_FILE.exists():
        raise FileNotFoundError(f"Day 2 file not found: {DAY2_FILE}")

    raw_df = pd.read_csv(DAY2_FILE)

    logger.info("Day 2 source records: %s", len(raw_df))

    # Convert date columns
    raw_df["created_date"] = pd.to_datetime(
        raw_df["created_date"], errors="coerce"
    )

    raw_df["modified_date"] = pd.to_datetime(
        raw_df["modified_date"], errors="coerce"
    )

    raw_df = raw_df.dropna(
        subset=["created_date", "modified_date"]
    )

    # Read previous watermarks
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

    # Identify incremental records
    delta_df = raw_df[
        (
            raw_df["created_date"] > pd.Timestamp(max_created_date)
        )
        |
        (
            raw_df["modified_date"] > pd.Timestamp(max_modified_date)
        )
    ].copy()

    logger.info("Incremental delta records: %s", len(delta_df))

    print("\nDAY 2 INCREMENTAL PROCESSING")
    print("Source records:", len(raw_df))
    print("Delta records:", len(delta_df))

    if delta_df.empty:
        logger.info("No new incremental records found.")
        print("No new records to process.")
        return

    clean_df = clean_hcp_dataframe(delta_df)

    logger.info("Cleaned delta records: %s", len(clean_df))

    scd2_updated = 0
    new_hcps = 0
    unchanged = 0

    tracked_columns = [
        "territory_code",
        "tier",
        "specialty",
        "clinic_city"
    ]

    effective_change_date = datetime(2026, 12, 6, 0, 0, 0)
    old_version_end = datetime(2026, 12, 5, 23, 59, 59)

    # Process each incremental HCP
    for _, row in clean_df.iterrows():

        hcp_id = row["hcp_id"]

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
                str(old_values[col]) != str(row[col])
                for col in tracked_columns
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

                # Insert new SCD Type 2 version
                insert_hcp_record(
                    cursor,
                    row,
                    effective_change_date
                )

                scd2_updated += 1

                logger.info("SCD Type 2 version created: %s", hcp_id)

            else:

                unchanged += 1

                logger.info("Unchanged HCP skipped: %s", hcp_id)

    # Update watermarks using the complete valid Day 2 batch
    batch_max_created = raw_df["created_date"].max().to_pydatetime()
    batch_max_modified = raw_df["modified_date"].max().to_pydatetime()

    cursor.execute("""
        UPDATE control_table
        SET
            max_created_date = GREATEST(max_created_date, %s),
            max_modified_date = GREATEST(max_modified_date, %s)
        WHERE table_id = 'Dim_HCP'
    """, (batch_max_created, batch_max_modified))

    logger.info("Day 2 watermarks updated.")

    print("\nDAY 2 LOAD SUMMARY")
    print("SCD Type 2 records updated:", scd2_updated)
    print("New HCPs inserted:", new_hcps)
    print("Unchanged records skipped:", unchanged)
    print("Total new dimension rows:", scd2_updated + new_hcps)


# ==========================================
# MAIN ETL EXECUTION
# ==========================================

def load_hcp_dimension():

    connection = None
    cursor = None

    try:

        logger.info("COMPLETE HCP ETL PIPELINE STARTED")

        print("\nStarting complete HCP ETL pipeline...")

        # Establish connection
        connection = create_connection()
        connection.start_transaction()
        cursor = connection.cursor()

        logger.info("Database connection established.")

        # Step 1: Day 1 baseline
        load_day1(cursor)

        # Step 2: Day 2 incremental processing
        load_day2(cursor)

        # Commit both phases together
        connection.commit()

        logger.info("COMPLETE HCP ETL PIPELINE SUCCESSFULLY COMPLETED")

        print("\nCOMPLETE HCP ETL PIPELINE SUCCESSFUL")

    except Exception as error:

        if connection and connection.is_connected():
            connection.rollback()

        logger.exception("COMPLETE HCP ETL PIPELINE FAILED")

        print("\nHCP ETL PIPELINE FAILED:", error)

        raise

    finally:

        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()

            logger.info("Database connection closed.")


# ==========================================
# SCRIPT EXECUTION
# ==========================================

if __name__ == "__main__":

    load_hcp_dimension()
