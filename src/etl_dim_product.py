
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

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)


# ==========================================
# LOGGING
# ==========================================

logging.basicConfig(
    filename=LOG_DIR / "product_ingestion.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    force=True
)

logger = logging.getLogger(__name__)


# ==========================================
# PRODUCT DIMENSION LOAD
# ==========================================

def load_product_dimension():

    connection = None
    cursor = None

    try:

        logger.info("PRODUCT LOAD STARTED")

        # STEP 1: Read source file

        if not SOURCE_FILE.exists():
            raise FileNotFoundError(SOURCE_FILE)

        raw_df = pd.read_csv(SOURCE_FILE)

        logger.info(
            "Source product records: %s",
            len(raw_df)
        )

        # STEP 2: Clean data

        clean_df = clean_product_dataframe(raw_df)

        logger.info(
            "Cleaned product records: %s",
            len(clean_df)
        )

        # STEP 3: Database connection

        connection = create_connection()

        connection.start_transaction()

        cursor = connection.cursor()

        # STEP 4: SCD TYPE 1 INSERT / UPDATE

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

        cursor.executemany(
            insert_query,
            records
        )

        affected_rows = cursor.rowcount

        # STEP 5: Commit transaction

        connection.commit()

        logger.info(
            "PRODUCT LOAD COMPLETED"
        )

        print("\nPRODUCT DIMENSION LOAD SUCCESSFUL")

        print("Source records:", len(raw_df))

        print("Cleaned records:", len(clean_df))

        print("Database affected rows:", affected_rows)

    except Exception as error:

        if connection and connection.is_connected():
            connection.rollback()

        logger.exception(
            "PRODUCT DIMENSION LOAD FAILED"
        )

        print("PRODUCT LOAD FAILED:", error)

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

    load_product_dimension()
