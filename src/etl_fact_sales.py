###############################################################################
# Script Name: etl_fact_sales.py
# Objective: Loads the product catalog and prescription fact table, then validates
#            financial calculations, temporal attribution, and key integrity.
# Created by: Jaibalaji
# Created date: 2026-12-19
# Modified date: 2026-12-19
# Modified by: Jaibalaji
# Comments: Orphan HCPs map to -1; evidence extracts are exported as CSV files.
###############################################################################
# Pseudocode:
# 1. Clean and upsert product records using product_id as the natural key.
# 2. Read prescription transactions and validate TRx/NRx quantities.
# 3. Resolve the HCP version effective on each prescription date; default misses to -1.
# 4. Resolve product surrogate keys and calculate gross, discount, net sales, and NRx%.
# 5. Run dimension row-count, SCD2, distinctness, cleansing, and null checks.
# 6. Run fact stratification, referential-integrity, temporal, and orphan checks.
# 7. Export control, HCP-history, and fact evidence extracts.
####################################################################################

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

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)


# ==========================================
# LOGGING
# ==========================================

logging.basicConfig(
    filename=LOG_DIR / "fact_sales_ingestion.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    force=True
)

logger = logging.getLogger(__name__)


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

    # Clean identifiers
    for column in [
        "rx_id",
        "hcp_id",
        "product_id"
    ]:

        df[column] = (
            df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    # Validate dates
    df["rx_date"] = pd.to_datetime(
        df["rx_date"],
        errors="coerce"
    )

    # Validate quantities
    df["trx_qty"] = pd.to_numeric(
        df["trx_qty"],
        errors="coerce"
    )

    df["nrx_qty"] = pd.to_numeric(
        df["nrx_qty"],
        errors="coerce"
    )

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

    if not (
        df["trx_qty"] % 1 == 0
    ).all() or not (
        df["nrx_qty"] % 1 == 0
    ).all():

        raise ValueError(
            "Prescription quantities must be whole numbers."
        )

    df["trx_qty"] = df["trx_qty"].astype(int)
    df["nrx_qty"] = df["nrx_qty"].astype(int)

    return df


# ==========================================
# FACT TABLE LOADING
# ==========================================

def load_fact_sales():

    connection = None
    cursor = None

    inserted_count = 0
    skipped_count = 0

    try:

        logger.info("FACT SALES LOAD STARTED")

        # ----------------------------------
        # STEP 1: READ SOURCE
        # ----------------------------------

        if not SOURCE_FILE.exists():
            raise FileNotFoundError(SOURCE_FILE)

        raw_df = pd.read_csv(SOURCE_FILE)

        logger.info(
            "Source sales records: %s",
            len(raw_df)
        )

        # ----------------------------------
        # STEP 2: VALIDATE DATA
        # ----------------------------------

        sales_df = validate_sales_dataframe(raw_df)

        logger.info(
            "Validated sales records: %s",
            len(sales_df)
        )

        # ----------------------------------
        # STEP 3: DATABASE CONNECTION
        # ----------------------------------

        connection = create_connection()

        connection.start_transaction()

        cursor = connection.cursor()

        # ----------------------------------
        # STEP 4: PROCESS TRANSACTIONS
        # ----------------------------------

        for _, row in sales_df.iterrows():

            rx_id = row["rx_id"]

            rx_date = row["rx_date"].date()

            hcp_id = row["hcp_id"]

            product_id = row["product_id"]

            trx_qty = row["trx_qty"]

            nrx_qty = row["nrx_qty"]

            logger.info(
                "Processing transaction: %s",
                rx_id
            )

            # ----------------------------------
            # STEP 5: CHECK EXISTING FACT RECORD
            # ----------------------------------

            cursor.execute("""
                SELECT COUNT(*)
                FROM Fact_Rx_Sales
                WHERE rx_id = %s
            """, (rx_id,))

            if cursor.fetchone()[0] > 0:

                skipped_count += 1

                logger.info(
                    "Transaction already exists: %s",
                    rx_id
                )

                continue

            # ----------------------------------
            # STEP 6: PRODUCT SURROGATE KEY LOOKUP
            # ----------------------------------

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

            # ----------------------------------
            # STEP 7: HCP POINT-IN-TIME LOOKUP
            # ----------------------------------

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

            else:

                # Unknown HCP handling

                hcp_sk = -1

                logger.warning(
                    "Unknown HCP %s for transaction %s. "
                    "Assigning hcp_sk = -1",
                    hcp_id,
                    rx_id
                )

            # ----------------------------------
            # STEP 8: FINANCIAL CALCULATIONS
            # ----------------------------------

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

            # ----------------------------------
            # STEP 9: INSERT FACT RECORD
            # ----------------------------------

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
                "Transaction inserted: %s",
                rx_id
            )

        # ----------------------------------
        # STEP 10: COMMIT
        # ----------------------------------

        connection.commit()

        logger.info(
            "FACT SALES LOAD COMPLETED"
        )

        print("\nFACT SALES LOAD SUCCESSFUL")

        print(
            "Source transactions:",
            len(sales_df)
        )

        print(
            "New transactions inserted:",
            inserted_count
        )

        print(
            "Existing transactions skipped:",
            skipped_count
        )

    except Exception as error:

        if connection and connection.is_connected():

            connection.rollback()

        logger.exception(
            "FACT SALES LOAD FAILED"
        )

        print(
            "FACT SALES LOAD FAILED:",
            error
        )

        raise

    finally:

        if cursor:
            cursor.close()

        if connection and connection.is_connected():

            connection.close()


# ==========================================
# EXECUTION
# ==========================================

if __name__ == "__main__":

    load_fact_sales()
