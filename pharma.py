
###############################################################################
# Script Name: main.py
# Objective: Executes the complete Commercial Pharma ETL pipeline.
# Comments: Centralised logging for all ETL modules.
###############################################################################

import logging
import sys
from pathlib import Path
from datetime import datetime

from src.etl_dim_hcp import load_hcp_dimension
from src.etl_dim_product import load_product_dimension
from src.etl_fact_sales import load_fact_sales



# ==========================================
# PROJECT PATHS
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)


# ==========================================
# CENTRAL LOGGING CONFIGURATION
# ==========================================

def setup_logging():

    # Generate a unique log filename for every execution
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    LOG_FILE = LOG_DIR / f"pharma_{timestamp}.log"

    logging.basicConfig(
        level=logging.INFO,

        format=(
            "%(asctime)s | "
            "%(levelname)-8s | "
            "%(name)s | "
            "%(message)s"
        ),

        handlers=[
            logging.FileHandler(
                LOG_FILE,
                mode="w",
                encoding="utf-8"
            ),

            logging.StreamHandler()
        ],

        force=True
    )

    logger = logging.getLogger("MAIN_PIPELINE")

    logger.info("pharma.py started at timestamp: %s", datetime.now())
    logger.info("Log file created: %s", LOG_FILE)

    return logger


# ==========================================
# EXECUTE INDIVIDUAL ETL STEPS
# ==========================================

def run_step(step_name, function, logger):

    logger.info("=" * 75)
    logger.info("STEP STARTED: %s", step_name)

    print("\n" + "=" * 65)
    print(f"STARTING: {step_name}")
    print("=" * 65)

    try:

        function()

        logger.info("STEP COMPLETED: %s", step_name)

        print(f"\nSUCCESS: {step_name}")

    except Exception as error:

        logger.exception(
            "STEP FAILED: %s | Error: %s",
            step_name,
            error
        )

        print(f"\nFAILED: {step_name}")
        print(f"Error: {error}")

        raise


# ==========================================
# MAIN ETL PIPELINE
# ==========================================

def main():

    logger = setup_logging()

    pipeline_start = datetime.now()

    pipeline_status = "FAILED"

    # --------------------------------------
    # PIPELINE START
    # --------------------------------------


    logger.info("=" * 75)
    logger.info("COMMERCIAL PHARMA ETL PIPELINE STARTED")
    logger.info("=" * 75)

    print("\nCOMMERCIAL PHARMA ETL PIPELINE")
    print("=" * 65)

    try:

        # STEP 1: HCP DIMENSION
        run_step(
            "HCP Baseline and Incremental Loading",
            load_hcp_dimension,
            logger
        )

        # STEP 2: PRODUCT DIMENSION
        run_step(
            "Product Dimension Loading",
            load_product_dimension,
            logger
        )

        # STEP 3: FACT SALES
        run_step(
            "Fact Sales Loading",
            load_fact_sales,
            logger
        )

        pipeline_status = "SUCCESS"

        logger.info("=" * 75)
        logger.info("COMPLETE ETL PIPELINE EXECUTED SUCCESSFULLY")
        logger.info("=" * 75)

        print("\n" + "=" * 65)
        print("COMPLETE ETL PIPELINE EXECUTED SUCCESSFULLY")
        print("=" * 65)

    except Exception as error:

        logger.exception(
            "ETL PIPELINE FAILED: %s",
            error
        )

        print("\nETL PIPELINE STOPPED DUE TO AN ERROR.")

        raise

    finally:

        # ----------------------------------
        # PIPELINE END
        # ----------------------------------

        pipeline_end = datetime.now()

        duration = pipeline_end - pipeline_start

        logger.info("=" * 75)

        logger.info(
            "PIPELINE STATUS: %s",
            pipeline_status
        )

        logger.info(
            "TOTAL EXECUTION TIME: %s",
            duration
        )

        logger.info(
            "pharma.py ended at timestamp: %s",
            pipeline_end.strftime("%Y-%m-%d %H:%M:%S")
        )

        logger.info("=" * 75)

        # Flush all log handlers
        logging.shutdown()


# ==========================================
# SCRIPT EXECUTION
# ==========================================

if __name__ == "__main__":

    try:
        main()

    except Exception:
        sys.exit(1)
