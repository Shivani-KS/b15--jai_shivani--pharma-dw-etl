
###############################################################################
# Script Name: etl_dim_product.py
# Objective: Extract, clean, validate and load product data into Dim_Product
#            using SCD Type 1.
# Created by: Jai Shivani
# Created date: 2026-12-19
# Modified date: 2026-12-22
# Modified by: Jai Shivani
# Comments: Uses centralised logging configured in main.py.
###############################################################################

"""
PRODUCT DIMENSION ETL EXECUTION FLOW

STEP 1: Check product source file.
STEP 2: Read product source data.
STEP 3: Stage product records.
STEP 4: Clean and standardise product records.
STEP 5: Validate cleaned product records.
STEP 6: Establish MySQL database connection.
STEP 7: Prepare records for database insertion.
STEP 8: Apply SCD Type 1 insert/update logic.
STEP 9: Commit database transaction.
STEP 10: Close database resources.
"""

import pandas as pd
import logging

from pathlib import Path

from src.db_connector import create_connection
from src.cleaning import clean_product_dataframe


# ==========================================
# PROJECT PATHS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_FILE = (
    BASE_DIR
    / "data"
    / "source"
    / "src_product_master.csv"
)


# ==========================================
# CENTRAL LOGGING
# ==========================================

logger = logging.getLogger(__name__)


def log_step(step_number, description, status):

    message = (
        f"STEP {step_number}: "
        f"{description} - {status}"
    )

    if status == "FAILED":
        logger.error(message)
    else:
        logger.info(message)


# ==========================================
# PRODUCT DIMENSION LOAD
# ==========================================

def load_product_dimension():

    connection = None
    cursor = None

    logger.info("=" * 65)
    logger.info("PRODUCT DIMENSION ETL STARTED")
    logger.info("=" * 65)

    try:

        print("\nStarting Product Dimension ETL...")

        # ----------------------------------
        # STEP 1: CHECK SOURCE FILE
        # ----------------------------------

        log_step(1, "CHECKING PRODUCT SOURCE FILE", "STARTED")

        if not SOURCE_FILE.exists():

            raise FileNotFoundError(
                f"Product source file not found: {SOURCE_FILE}"
            )

        logger.info("Product source file: %s", SOURCE_FILE)

        log_step(1, "CHECKING PRODUCT SOURCE FILE", "COMPLETED")

        # ----------------------------------
        # STEP 2: READ SOURCE DATA
        # ----------------------------------

        log_step(2, "READING PRODUCT SOURCE DATA", "STARTED")

        raw_df = pd.read_csv(SOURCE_FILE)

        logger.info(
            "Product source records read: %s",
            len(raw_df)
        )

        if raw_df.empty:
            raise ValueError(
                "Product source file contains no records."
            )

        logger.info(
            "Product source columns: %s",
            list(raw_df.columns)
        )

        log_step(2, "READING PRODUCT SOURCE DATA", "COMPLETED")

        # ----------------------------------
        # STEP 3: STAGE RAW DATA
        # ----------------------------------

        log_step(3, "STAGING PRODUCT SOURCE DATA", "STARTED")

        staging_df = raw_df.copy()

        logger.info(
            "Product staging records: %s",
            len(staging_df)
        )

        log_step(3, "STAGING PRODUCT SOURCE DATA", "COMPLETED")

        # ----------------------------------
        # STEP 4: CLEAN PRODUCT DATA
        # ----------------------------------

        log_step(4, "CLEANING AND STANDARDISING PRODUCT DATA", "STARTED")

        clean_df = clean_product_dataframe(staging_df)

        logger.info(
            "Product records after cleansing: %s",
            len(clean_df)
        )

        logger.info(
            "Product records removed during cleansing: %s",
            len(raw_df) - len(clean_df)
        )

        log_step(4, "CLEANING AND STANDARDISING PRODUCT DATA", "COMPLETED")

        # ----------------------------------
        # STEP 5: VALIDATE CLEANED DATA
        # ----------------------------------

        log_step(5, "VALIDATING CLEANED PRODUCT RECORDS", "STARTED")

        if clean_df.empty:
            raise ValueError(
                "No valid product records available for loading."
            )

        required_columns = [
            "product_id",
            "brand_name",
            "therapeutic_area",
            "unit_price",
            "rebate_pct",
            "launch_date",
            "launch_year"
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in clean_df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing required product columns: {missing_columns}"
            )

        if clean_df[required_columns].isnull().any().any():
            raise ValueError(
                "Null values found in mandatory cleaned product columns."
            )

        if (clean_df["unit_price"] <= 0).any():
            raise ValueError(
                "Invalid product unit price detected."
            )

        if (
            (clean_df["rebate_pct"] < 0)
            | (clean_df["rebate_pct"] > 100)
        ).any():
            raise ValueError(
                "Invalid product rebate percentage detected."
            )

        logger.info(
            "Product validation successful. Valid records: %s",
            len(clean_df)
        )

        log_step(5, "VALIDATING CLEANED PRODUCT RECORDS", "COMPLETED")

        # ----------------------------------
        # STEP 6: DATABASE CONNECTION
        # ----------------------------------

        log_step(6, "CONNECTING TO MYSQL DATABASE", "STARTED")

        connection = create_connection()

        if connection is None:
            raise ConnectionError(
                "MySQL database connection could not be established."
            )

        connection.start_transaction()

        cursor = connection.cursor()

        logger.info("MySQL database connection established.")
        logger.info("Product transaction started.")

        log_step(6, "CONNECTING TO MYSQL DATABASE", "COMPLETED")

        # ----------------------------------
        # STEP 7: PREPARE DATABASE RECORDS
        # ----------------------------------

        log_step(7, "PREPARING PRODUCT RECORDS FOR DATABASE", "STARTED")

        records = []

        for _, row in clean_df.iterrows():

            records.append((

                row["product_id"],
                row["brand_name"],
                row["therapeutic_area"],
                float(row["unit_price"]),
                float(row["rebate_pct"]),
                row["launch_date"].date(),
                int(row["launch_year"])

            ))

        logger.info(
            "Product records prepared for insertion: %s",
            len(records)
        )

        log_step(7, "PREPARING PRODUCT RECORDS FOR DATABASE", "COMPLETED")

        # ----------------------------------
        # STEP 8: SCD TYPE 1 INSERT / UPDATE
        # ----------------------------------

        log_step(8, "APPLYING SCD TYPE 1 PRODUCT INSERT/UPDATE", "STARTED")

        insert_query = """
            INSERT INTO Dim_Product (

                product_id,
                brand_name,
                therapeutic_area,
                unit_price,
                rebate_pct,
                launch_date,
                launch_year

            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)

            ON DUPLICATE KEY UPDATE

                brand_name = VALUES(brand_name),
                therapeutic_area = VALUES(therapeutic_area),
                unit_price = VALUES(unit_price),
                rebate_pct = VALUES(rebate_pct),
                launch_date = VALUES(launch_date),
                launch_year = VALUES(launch_year)
        """

        cursor.executemany(
            insert_query,
            records
        )

        affected_rows = cursor.rowcount

        logger.info(
            "Product database affected rows: %s",
            affected_rows
        )

        logger.info(
            "Product records processed: %s",
            len(records)
        )

        log_step(8, "APPLYING SCD TYPE 1 PRODUCT INSERT/UPDATE", "COMPLETED")

        # ----------------------------------
        # STEP 9: COMMIT TRANSACTION
        # ----------------------------------

        log_step(9, "COMMITTING PRODUCT DATABASE TRANSACTION", "STARTED")

        connection.commit()

        logger.info(
            "Product database transaction committed successfully."
        )

        log_step(9, "COMMITTING PRODUCT DATABASE TRANSACTION", "COMPLETED")

        # ----------------------------------
        # FINAL SUMMARY
        # ----------------------------------

        logger.info("=" * 65)
        logger.info("PRODUCT DIMENSION ETL SUMMARY")
        logger.info("Source records: %s", len(raw_df))
        logger.info("Cleaned records: %s", len(clean_df))
        logger.info("Records prepared: %s", len(records))
        logger.info("Database affected rows: %s", affected_rows)
        logger.info("PRODUCT DIMENSION ETL COMPLETED SUCCESSFULLY")
        logger.info("=" * 65)

        print("\nPRODUCT DIMENSION LOAD SUCCESSFUL")
        print("Source records:", len(raw_df))
        print("Cleaned records:", len(clean_df))
        print("Records prepared:", len(records))
        print("Database affected rows:", affected_rows)

    except Exception as error:

        if connection and connection.is_connected():

            connection.rollback()

            logger.warning(
                "Product transaction rolled back."
            )

        logger.exception(
            "PRODUCT DIMENSION ETL FAILED: %s",
            error
        )

        print("\nPRODUCT LOAD FAILED:", error)

        raise

    finally:

        # ----------------------------------
        # STEP 10: CLOSE DATABASE RESOURCES
        # ----------------------------------

        log_step(10, "CLOSING PRODUCT DATABASE RESOURCES", "STARTED")

        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()

        logger.info(
            "Product database connection and cursor closed."
        )

        log_step(10, "CLOSING PRODUCT DATABASE RESOURCES", "COMPLETED")


# ==========================================
# SCRIPT EXECUTION
# ==========================================

if __name__ == "__main__":

    # Standalone execution retained for testing.
    # When called through main.py, centralised
    # logging is used.

    load_product_dimension()
