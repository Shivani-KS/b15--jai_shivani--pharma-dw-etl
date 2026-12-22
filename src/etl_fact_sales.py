
###############################################################################
# Script Name: etl_fact_sales.py
# Objective: Load prescription transactions into Fact_Rx_Sales and validate
#            financial calculations, temporal attribution and key integrity.
# Created by: Jai Shivani
# Created date: 2026-12-19
# Modified date: 2026-12-22
# Modified by: Jai Shivani
# Comments: Uses centralised logging configured in main.py.
###############################################################################

"""
FACT SALES ETL EXECUTION FLOW

STEP 1: Check prescription sales source file.
STEP 2: Read prescription sales data.
STEP 3: Stage raw sales records.
STEP 4: Validate sales data.
STEP 5: Establish MySQL database connection.
STEP 6: Check for existing prescription transactions.
STEP 7: Perform Product surrogate key lookup.
STEP 8: Perform HCP point-in-time surrogate key lookup.
STEP 9: Calculate financial measures.
STEP 10: Insert records into Fact_Rx_Sales.
STEP 11: Commit database transaction.
STEP 12: Close database resources.
"""

import pandas as pd
import logging

from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP

from src.db_connector import create_connection


# ==========================================
# PROJECT PATHS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_FILE = (
    BASE_DIR
    / "data"
    / "source"
    / "src_rx_sales.csv"
)


# ==========================================
# CENTRAL LOGGING
# ==========================================

# Logging configuration is managed by main.py.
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
# DECIMAL ROUNDING
# ==========================================

def round_amount(value):

    return value.quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP
    )


# ==========================================
# FACT TABLE VALIDATION
# ==========================================

def validate_sales_dataframe(df):

    logger.info("Starting sales data validation.")

    df = df.copy()

    df.columns = df.columns.str.strip().str.lower()

    required_columns = [
        "rx_id",
        "rx_date",
        "hcp_id",
        "product_id",
        "trx_qty",
        "nrx_qty"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:

        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    logger.info("Required sales columns verified.")

    # Clean identifiers
    for column in ["rx_id", "hcp_id", "product_id"]:

        df[column] = (
            df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    logger.info("Sales identifiers standardised.")

    # Validate dates
    df["rx_date"] = pd.to_datetime(
        df["rx_date"],
        errors="coerce"
    )

    logger.info("Prescription dates converted.")

    # Validate quantities
    df["trx_qty"] = pd.to_numeric(
        df["trx_qty"],
        errors="coerce"
    )

    df["nrx_qty"] = pd.to_numeric(
        df["nrx_qty"],
        errors="coerce"
    )

    logger.info("Prescription quantities converted.")

    if df.isnull().any().any():

        raise ValueError(
            "NULL or invalid values found in mandatory fact columns."
        )

    if df["rx_id"].duplicated().any():

        raise ValueError(
            "Duplicate prescription transaction IDs found."
        )

    if (df["trx_qty"] <= 0).any():

        raise ValueError(
            "TRx quantity must be greater than zero."
        )

    if (df["nrx_qty"] < 0).any():

        raise ValueError(
            "NRx quantity cannot be negative."
        )

    if (df["nrx_qty"] > df["trx_qty"]).any():

        raise ValueError(
            "NRx quantity cannot exceed TRx quantity."
        )

    if not (df["trx_qty"] % 1 == 0).all() or not (
        df["nrx_qty"] % 1 == 0
    ).all():

        raise ValueError(
            "Prescription quantities must be whole numbers."
        )

    df["trx_qty"] = df["trx_qty"].astype(int)
    df["nrx_qty"] = df["nrx_qty"].astype(int)

    logger.info(
        "Sales validation completed. Valid records: %s",
        len(df)
    )

    return df


# ==========================================
# FACT TABLE LOADING
# ==========================================

def load_fact_sales():

    connection = None
    cursor = None

    inserted_count = 0
    skipped_count = 0
    unknown_hcp_count = 0

    logger.info("=" * 65)
    logger.info("FACT SALES ETL STARTED")
    logger.info("=" * 65)

    try:

        print("\nStarting Fact Sales ETL...")

        # ----------------------------------
        # STEP 1: CHECK SOURCE FILE
        # ----------------------------------

        log_step(1, "CHECKING SALES SOURCE FILE", "STARTED")

        if not SOURCE_FILE.exists():

            raise FileNotFoundError(
                f"Sales source file not found: {SOURCE_FILE}"
            )

        logger.info("Sales source file: %s", SOURCE_FILE)

        log_step(1, "CHECKING SALES SOURCE FILE", "COMPLETED")

        # ----------------------------------
        # STEP 2: READ SOURCE DATA
        # ----------------------------------

        log_step(2, "READING PRESCRIPTION SALES DATA", "STARTED")

        raw_df = pd.read_csv(SOURCE_FILE)

        logger.info(
            "Source sales records read: %s",
            len(raw_df)
        )

        logger.info(
            "Source sales columns: %s",
            list(raw_df.columns)
        )

        if raw_df.empty:

            raise ValueError(
                "Sales source file contains no records."
            )

        log_step(2, "READING PRESCRIPTION SALES DATA", "COMPLETED")

        # ----------------------------------
        # STEP 3: STAGE RAW DATA
        # ----------------------------------

        log_step(3, "STAGING RAW SALES DATA", "STARTED")

        staging_df = raw_df.copy()

        logger.info(
            "Sales staging records: %s",
            len(staging_df)
        )

        log_step(3, "STAGING RAW SALES DATA", "COMPLETED")

        # ----------------------------------
        # STEP 4: VALIDATE SALES DATA
        # ----------------------------------

        log_step(4, "VALIDATING SALES RECORDS", "STARTED")

        sales_df = validate_sales_dataframe(staging_df)

        logger.info(
            "Validated sales records: %s",
            len(sales_df)
        )

        logger.info(
            "Sales records rejected during validation: %s",
            len(raw_df) - len(sales_df)
        )

        log_step(4, "VALIDATING SALES RECORDS", "COMPLETED")

        # ----------------------------------
        # STEP 5: DATABASE CONNECTION
        # ----------------------------------

        log_step(5, "CONNECTING TO MYSQL DATABASE", "STARTED")

        connection = create_connection()

        if connection is None:

            raise ConnectionError(
                "MySQL database connection could not be established."
            )

        connection.start_transaction()

        cursor = connection.cursor()

        logger.info("MySQL database connection established.")
        logger.info("Fact sales transaction started.")

        log_step(5, "CONNECTING TO MYSQL DATABASE", "COMPLETED")

        # ----------------------------------
        # STEP 6: PROCESS SALES TRANSACTIONS
        # ----------------------------------

        logger.info(
            "STEP 6: PROCESSING SALES TRANSACTIONS - STARTED"
        )

        for index, row in sales_df.iterrows():

            rx_id = row["rx_id"]
            rx_date = row["rx_date"].date()
            hcp_id = row["hcp_id"]
            product_id = row["product_id"]
            trx_qty = row["trx_qty"]
            nrx_qty = row["nrx_qty"]

            logger.info(
                "Processing transaction %s of %s: %s",
                index + 1,
                len(sales_df),
                rx_id
            )

            # ----------------------------------
            # STEP 6.1: CHECK EXISTING FACT RECORD
            # ----------------------------------

            logger.info(
                "Checking whether transaction %s already exists.",
                rx_id
            )

            cursor.execute("""
                SELECT COUNT(*)
                FROM Fact_Rx_Sales
                WHERE rx_id = %s
            """, (rx_id,))

            if cursor.fetchone()[0] > 0:

                skipped_count += 1

                logger.info(
                    "Transaction already exists. Skipping: %s",
                    rx_id
                )

                continue

            logger.info(
                "Transaction does not exist. Proceeding: %s",
                rx_id
            )

            # ----------------------------------
            # STEP 7: PRODUCT SURROGATE KEY LOOKUP
            # ----------------------------------

            logger.info(
                "Looking up Product surrogate key for %s.",
                product_id
            )

            cursor.execute("""
                SELECT
                    product_sk,
                    unit_price,
                    rebate_pct
                FROM Dim_Product
                WHERE product_id = %s
            """, (product_id,))

            product = cursor.fetchone()

            if product is None:

                raise ValueError(
                    f"Product not found: {product_id}"
                )

            product_sk = product[0]

            unit_price = Decimal(str(product[1]))
            rebate_pct = Decimal(str(product[2]))

            logger.info(
                "Product lookup successful | Product ID: %s | "
                "Product SK: %s | Unit Price: %s | Rebate: %s",
                product_id,
                product_sk,
                unit_price,
                rebate_pct
            )

            # ----------------------------------
            # STEP 8: HCP POINT-IN-TIME LOOKUP
            # ----------------------------------

            logger.info(
                "Performing HCP point-in-time lookup | "
                "HCP ID: %s | Prescription Date: %s",
                hcp_id,
                rx_date
            )

            cursor.execute("""
                SELECT hcp_sk
                FROM Dim_HCP
                WHERE hcp_id = %s
                  AND DATE(%s) BETWEEN
                      DATE(eff_start_date)
                      AND DATE(eff_end_date)
                ORDER BY eff_start_date DESC
            """, (
                hcp_id,
                rx_date
            ))

            hcp_results = cursor.fetchall()

            if len(hcp_results) > 1:

                raise ValueError(
                    f"Multiple HCP versions found for "
                    f"{hcp_id} on {rx_date}"
                )

            if hcp_results:

                hcp_sk = hcp_results[0][0]

                logger.info(
                    "HCP lookup successful | HCP ID: %s | "
                    "HCP SK: %s | Prescription Date: %s",
                    hcp_id,
                    hcp_sk,
                    rx_date
                )

            else:

                hcp_sk = -1
                unknown_hcp_count += 1

                logger.warning(
                    "Unknown HCP %s for transaction %s. "
                    "Assigning hcp_sk = -1",
                    hcp_id,
                    rx_id
                )

            # ----------------------------------
            # STEP 9: FINANCIAL CALCULATIONS
            # ----------------------------------

            logger.info(
                "Calculating financial measures for transaction: %s",
                rx_id
            )

            gross_sales = round_amount(
                Decimal(trx_qty) * unit_price
            )

            discount_amount = round_amount(
                gross_sales * rebate_pct / Decimal("100")
            )

            net_sales = round_amount(
                gross_sales - discount_amount
            )

            nrx_pct = round_amount(
                Decimal(nrx_qty)
                / Decimal(trx_qty)
                * Decimal("100")
            )

            logger.info(
                "Financial calculations completed | "
                "RX ID: %s | TRx Qty: %s | NRx Qty: %s | "
                "Gross: %s | Discount: %s | Net: %s | NRx%%: %s",
                rx_id,
                trx_qty,
                nrx_qty,
                gross_sales,
                discount_amount,
                net_sales,
                nrx_pct
            )

            # ----------------------------------
            # STEP 10: INSERT FACT RECORD
            # ----------------------------------

            logger.info(
                "Inserting transaction into Fact_Rx_Sales: %s",
                rx_id
            )

            insert_query = """
                INSERT INTO Fact_Rx_Sales (

                    rx_id,
                    rx_date,
                    hcp_sk,
                    product_sk,
                    trx_qty,
                    nrx_qty,
                    gross_sales_amt,
                    discount_amt,
                    net_sales_amt,
                    nrx_pct

                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
            """

            cursor.execute(
                insert_query,
                (
                    rx_id,
                    rx_date,
                    hcp_sk,
                    product_sk,
                    trx_qty,
                    nrx_qty,
                    gross_sales,
                    discount_amount,
                    net_sales,
                    nrx_pct
                )
            )

            inserted_count += 1

            logger.info(
                "Transaction inserted successfully: %s",
                rx_id
            )

        logger.info(
            "STEP 6: PROCESSING SALES TRANSACTIONS - COMPLETED"
        )

        # ----------------------------------
        # STEP 11: COMMIT TRANSACTION
        # ----------------------------------

        log_step(11, "COMMITTING FACT SALES TRANSACTION", "STARTED")

        connection.commit()

        logger.info(
            "Fact sales database transaction committed successfully."
        )

        log_step(11, "COMMITTING FACT SALES TRANSACTION", "COMPLETED")

        # ----------------------------------
        # FINAL SUMMARY
        # ----------------------------------

        logger.info("=" * 65)
        logger.info("FACT SALES ETL SUMMARY")
        logger.info("Source transactions: %s", len(sales_df))
        logger.info("New transactions inserted: %s", inserted_count)
        logger.info("Existing transactions skipped: %s", skipped_count)
        logger.info("Unknown HCP transactions: %s", unknown_hcp_count)
        logger.info("FACT SALES ETL COMPLETED SUCCESSFULLY")
        logger.info("=" * 65)

        print("\nFACT SALES LOAD SUCCESSFUL")

        print("Source transactions:", len(sales_df))
        print("New transactions inserted:", inserted_count)
        print("Existing transactions skipped:", skipped_count)
        print("Unknown HCP transactions:", unknown_hcp_count)

    except Exception as error:

        if connection and connection.is_connected():

            connection.rollback()

            logger.warning(
                "Fact sales transaction rolled back."
            )

        logger.exception(
            "FACT SALES ETL FAILED: %s",
            error
        )

        print("\nFACT SALES LOAD FAILED:", error)

        raise

    finally:

        # ----------------------------------
        # STEP 12: CLOSE DATABASE RESOURCES
        # ----------------------------------

        log_step(12, "CLOSING FACT SALES DATABASE RESOURCES", "STARTED")

        if cursor:
            cursor.close()

        if connection and connection.is_connected():

            connection.close()

        logger.info(
            "Fact sales database connection and cursor closed."
        )

        log_step(12, "CLOSING FACT SALES DATABASE RESOURCES", "COMPLETED")


# ==========================================
# SCRIPT EXECUTION
# ==========================================

if __name__ == "__main__":

    # Standalone execution retained for testing.
    # When called through main.py, centralised
    # logging is used.

    load_fact_sales()
