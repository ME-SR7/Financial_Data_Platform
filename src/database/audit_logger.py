
from sqlalchemy import text

from src.database.db_connection import engine


# --------------------------------------------------
# 1. Save pipeline execution audit
# --------------------------------------------------

def save_pipeline_audit(
    run_id,
    start_time,
    end_time,
    execution_time_seconds,
    pipeline_status,
    downloaded_files=0,
    cleaned_records=0,
    rejected_records=0,
    integrated_records=0,
    enriched_records=0,
    validation_status=None,
    error_message=None
):

    query = text("""
        INSERT INTO public.etl_pipeline_audit (
            run_id,
            start_time,
            end_time,
            execution_time_seconds,
            pipeline_status,
            downloaded_files,
            cleaned_records,
            rejected_records,
            integrated_records,
            enriched_records,
            validation_status,
            error_message
        )
        VALUES (
            :run_id,
            :start_time,
            :end_time,
            :execution_time_seconds,
            :pipeline_status,
            :downloaded_files,
            :cleaned_records,
            :rejected_records,
            :integrated_records,
            :enriched_records,
            :validation_status,
            :error_message
        )
    """)

    values = {
        "run_id": run_id,
        "start_time": start_time,
        "end_time": end_time,
        "execution_time_seconds": execution_time_seconds,
        "pipeline_status": pipeline_status,
        "downloaded_files": downloaded_files,
        "cleaned_records": cleaned_records,
        "rejected_records": rejected_records,
        "integrated_records": integrated_records,
        "enriched_records": enriched_records,
        "validation_status": validation_status,
        "error_message": error_message
    }

    with engine.begin() as connection:
        connection.execute(query, values)

    print("Pipeline audit record saved successfully!")


# --------------------------------------------------
# 2. Save individual ingestion failures
# --------------------------------------------------

def save_ingestion_failures(run_id, failed_downloads):

    # No failed downloads: nothing to insert.
    if not failed_downloads:
        print("No ingestion failures to record.")
        return 0

    # Create the table if it does not already exist.
    create_table_sql = text("""
        CREATE TABLE IF NOT EXISTS public.etl_ingestion_failures (
            run_id VARCHAR(50) NOT NULL,
            symbol VARCHAR(30) NOT NULL,
            error_message TEXT,
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (run_id, symbol)
        );
    """)

    # Insert failed stock downloads.
    insert_sql = text("""
        INSERT INTO public.etl_ingestion_failures (
            run_id,
            symbol,
            error_message
        )
        VALUES (
            :run_id,
            :symbol,
            :error_message
        )
        ON CONFLICT (run_id, symbol)
        DO UPDATE SET
            error_message = EXCLUDED.error_message,
            created_at = CURRENT_TIMESTAMP;
    """)

    values = [
        {
            "run_id": run_id,
            "symbol": item["symbol"],
            "error_message": item["error"]
        }
        for item in failed_downloads
    ]

    with engine.begin() as connection:

        connection.execute(create_table_sql)

        connection.execute(insert_sql, values)

    print(
        f"{len(values)} ingestion failure records saved successfully!"
    )

    return len(values)
