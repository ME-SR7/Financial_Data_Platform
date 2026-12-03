
import logging
import time

from pathlib import Path
from datetime import datetime, timezone

# --------------------------------------------------
# 1. Import project modules
# --------------------------------------------------

from src.ingestion.fetch_stock_data import fetch_stock_data
from src.transformation.clean_stock_data import clean_all_stock_data
from src.integration.integrate_stock_data import integrate_stock_data
from src.enrichment.enrich_stock_data import enrich_stock_data
from src.validation.validate_stock_data import validate_stock_data

from src.database.load_stock_data import load_stock_data

from src.database.audit_logger import (
    save_pipeline_audit,
    save_ingestion_failures
)


# --------------------------------------------------
# 2. Define project paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]

LOG_FOLDER = BASE_DIR / "logs"

LOG_FOLDER.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_FOLDER / "etl_pipeline.log"


# --------------------------------------------------
# 3. Configure logging
# --------------------------------------------------

logger = logging.getLogger("financial_etl")

logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - %(message)s"
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()

    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# --------------------------------------------------
# 4. Main ETL pipeline
# --------------------------------------------------

def run_pipeline():

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    start_datetime = datetime.now(timezone.utc)

    timer_start = time.perf_counter()

    # Initialize metrics

    successful_downloads = 0
    failed_downloads = []

    cleaned_records = 0
    rejected_records = 0
    integrated_records = 0
    enriched_records = 0
    loaded_records = 0
    total_database_records = 0
    lineage_records = 0

    status = "FAILED"
    validation_status = None
    error_message = None

    validation_df = None

    logger.info("=" * 50)
    logger.info("FINANCIAL DATA INTELLIGENCE PLATFORM")
    logger.info("ETL PIPELINE STARTED")
    logger.info("=" * 50)

    try:

        # ------------------------------------------
        # STEP 1: DATA INGESTION
        # ------------------------------------------

        logger.info("STEP 1: DATA INGESTION STARTED")

        ingestion_result = fetch_stock_data()

        run_id = ingestion_result["run_id"]

        successful_downloads = (
            ingestion_result["successful_downloads"]
        )

        failed_downloads = (
            ingestion_result["failed_downloads"]
        )

        ingestion_status = ingestion_result["status"]

        logger.info("Run ID: %s", run_id)

        logger.info(
            "Ingestion status: %s",
            ingestion_status
        )

        logger.info(
            "Successful downloads: %s",
            successful_downloads
        )

        logger.info(
            "Failed downloads: %s",
            len(failed_downloads)
        )

        # Log each failed stock separately

        for item in failed_downloads:

            logger.error(
                "Stock download failed: %s | Error: %s",
                item["symbol"],
                item["error"]
            )

        # ------------------------------------------
        # HANDLE NO NEW DATA
        # ------------------------------------------

        if ingestion_status == "NO_NEW_DATA":

            status = "NO_NEW_DATA"

            validation_status = "NOT_RUN"

            logger.info("No new stock data available.")

            logger.info("Skipping remaining ETL stages.")

        elif ingestion_status == "FAILED":

            raise RuntimeError(
                "All stock downloads failed. "
                "Remaining ETL stages stopped."
            )

        elif ingestion_status in ("SUCCESS", "PARTIAL_SUCCESS"):

            logger.info(
                "Ingestion completed. Processing %s "
                "successful stock downloads.",
                successful_downloads
            )

            if failed_downloads:

                logger.warning(
                    "Continuing pipeline with partial data. "
                    "%s stock downloads failed.",
                    len(failed_downloads)
                )

            # --------------------------------------
            # STEP 2: DATA CLEANING
            # --------------------------------------

            logger.info("STEP 2: DATA CLEANING STARTED")

            clean_summary = clean_all_stock_data(run_id)

            if clean_summary.empty:

                raise RuntimeError(
                    "Cleaning produced no summary."
                )

            if len(clean_summary) != successful_downloads:

                raise RuntimeError(
                    "Some downloaded files failed during cleaning."
                )

            cleaned_records = int(
                clean_summary["valid_records"].sum()
            )

            rejected_records = int(
                clean_summary["rejected_records"].sum()
            )

            logger.info(
                "Successfully cleaned files: %s",
                len(clean_summary)
            )

            logger.info(
                "Valid records: %s",
                cleaned_records
            )

            logger.info(
                "Rejected records: %s",
                rejected_records
            )

            logger.info("STEP 2: DATA CLEANING COMPLETED")

            # --------------------------------------
            # STEP 3: DATA INTEGRATION
            # --------------------------------------

            logger.info("STEP 3: DATA INTEGRATION STARTED")

            integrated_df = integrate_stock_data(run_id)

            if integrated_df.empty:

                raise RuntimeError(
                    "Integration produced no records."
                )

            integrated_records = len(integrated_df)

            logger.info(
                "Integrated records: %s",
                integrated_records
            )

            logger.info("STEP 3: DATA INTEGRATION COMPLETED")

            # --------------------------------------
            # STEP 4: DATA ENRICHMENT
            # --------------------------------------

            logger.info("STEP 4: DATA ENRICHMENT STARTED")

            enriched_df = enrich_stock_data()

            if enriched_df.empty:

                raise RuntimeError(
                    "Enrichment produced no records."
                )

            enriched_records = len(enriched_df)

            logger.info(
                "Enriched records: %s",
                enriched_records
            )

            logger.info("STEP 4: DATA ENRICHMENT COMPLETED")

            # --------------------------------------
            # STEP 5: DATA VALIDATION
            # --------------------------------------

            logger.info("STEP 5: DATA VALIDATION STARTED")

            validation_df = validate_stock_data()

            if validation_df.empty:

                raise RuntimeError(
                    "Validation report is empty."
                )

            status_rows = validation_df.loc[
                validation_df["validation_check"]
                == "validation_status",
                "result"
            ]

            if status_rows.empty:

                raise RuntimeError(
                    "Validation status not found in report."
                )

            validation_status = str(
                status_rows.iloc[0]
            )

            logger.info(
                "Data Quality Validation Status: %s",
                validation_status
            )

            # --------------------------------------
            # DATA QUALITY GATE
            # --------------------------------------

            if validation_status != "PASS":

                raise RuntimeError(
                    "Data quality validation failed. "
                    "PostgreSQL loading is blocked."
                )

            logger.info("DATA QUALITY GATE PASSED")

            logger.info("STEP 5: DATA VALIDATION COMPLETED")

            # --------------------------------------
            # STEP 6: POSTGRESQL DATA LOADING
            # --------------------------------------

            logger.info("STEP 6: POSTGRESQL LOADING STARTED")

            loading_result = load_stock_data(
                run_id=run_id,
                validation_status=validation_status
            )

            loaded_records = (
                loading_result["loaded_records"]
            )

            total_database_records = (
                loading_result["total_records"]
            )

            lineage_records = (
                loading_result["lineage_records"]
            )

            logger.info(
                "Records processed in this load: %s",
                loaded_records
            )

            logger.info(
                "Total records in PostgreSQL: %s",
                total_database_records
            )

            logger.info(
                "Lineage records created: %s",
                lineage_records
            )

            logger.info(
                "STEP 6: POSTGRESQL LOADING COMPLETED"
            )

            # --------------------------------------
            # FINAL PIPELINE STATUS
            # --------------------------------------

            if failed_downloads:

                status = "PARTIAL_SUCCESS"

                logger.warning(
                    "ETL PIPELINE COMPLETED WITH PARTIAL SUCCESS."
                )

            else:

                status = "SUCCESS"

                logger.info(
                    "ETL PIPELINE COMPLETED SUCCESSFULLY"
                )

        else:

            raise RuntimeError(
                f"Unknown ingestion status: {ingestion_status}"
            )

    except Exception as error:

        error_message = str(error)

        status = "FAILED"

        logger.exception("ETL PIPELINE FAILED")

        raise

    finally:

        # ------------------------------------------
        # STEP 7: SAVE INGESTION FAILURE DETAILS
        # ------------------------------------------

        try:

            save_ingestion_failures(
                run_id=run_id,
                failed_downloads=failed_downloads
            )

        except Exception:

            logger.exception(
                "Failed to save ingestion failure records!"
            )

        # ------------------------------------------
        # STEP 8: SAVE PIPELINE AUDIT
        # ------------------------------------------

        end_datetime = datetime.now(timezone.utc)

        total_time = round(
            time.perf_counter() - timer_start,
            2
        )

        logger.info("Saving ETL audit record...")

        try:

            save_pipeline_audit(
                run_id=run_id,
                start_time=start_datetime,
                end_time=end_datetime,
                execution_time_seconds=total_time,
                pipeline_status=status,
                downloaded_files=successful_downloads,
                cleaned_records=cleaned_records,
                rejected_records=rejected_records,
                integrated_records=integrated_records,
                enriched_records=enriched_records,
                validation_status=validation_status,
                error_message=error_message
            )

            logger.info(
                "Audit record saved for Run ID: %s",
                run_id
            )

        except Exception:

            logger.exception(
                "Failed to save ETL audit record!"
            )

    # ----------------------------------------------
    # FINAL EXECUTION SUMMARY
    # ----------------------------------------------

    logger.info("=" * 50)
    logger.info("ETL PIPELINE EXECUTION SUMMARY")

    logger.info("Run ID: %s", run_id)

    logger.info("Status: %s", status)

    logger.info(
        "Successful downloads: %s",
        successful_downloads
    )

    logger.info(
        "Failed downloads: %s",
        len(failed_downloads)
    )

    for item in failed_downloads:

        logger.info(
            "Failed symbol: %s | Reason: %s",
            item["symbol"],
            item["error"]
        )

    logger.info("Cleaned records: %s", cleaned_records)

    logger.info("Rejected records: %s", rejected_records)

    logger.info("Integrated records: %s", integrated_records)

    logger.info("Enriched records: %s", enriched_records)

    logger.info("Loaded records: %s", loaded_records)

    logger.info("Lineage records: %s", lineage_records)

    logger.info(
        "Total PostgreSQL records: %s",
        total_database_records
    )

    logger.info("Validation status: %s", validation_status)

    logger.info("Total execution time: %s seconds", total_time)

    logger.info("=" * 50)

    return {
        "run_id": run_id,
        "status": status,
        "successful_downloads": successful_downloads,
        "failed_downloads": failed_downloads,
        "cleaned_records": cleaned_records,
        "rejected_records": rejected_records,
        "integrated_records": integrated_records,
        "enriched_records": enriched_records,
        "loaded_records": loaded_records,
        "lineage_records": lineage_records,
        "total_database_records": total_database_records,
        "validation_status": validation_status,
        "validation_report": validation_df,
        "execution_time_seconds": total_time
    }


# --------------------------------------------------
# 5. Execute pipeline
# --------------------------------------------------

if __name__ == "__main__":

    try:

        result = run_pipeline()

        print("\nFinal Pipeline Result:")

        print(result)

    except Exception as error:

        print("\nETL PIPELINE FAILED!")

        print("Error:", error)

        raise
