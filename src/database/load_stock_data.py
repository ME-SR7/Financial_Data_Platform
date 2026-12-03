
import pandas as pd
from pathlib import Path
from uuid import uuid4
from sqlalchemy import text

from src.database.db_connection import engine


# --------------------------------------------------
# 1. Define project paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

ENRICHED_FILE = (
    BASE_DIR / "data" / "enriched" / "enriched_stock_data.csv"
)


# --------------------------------------------------
# 2. Load enriched data into PostgreSQL
# --------------------------------------------------

def load_stock_data(run_id=None, validation_status="PASS"):

    print("\nStarting PostgreSQL data loading...")

    # Generate run_id only for independent execution.
    # When called from run_pipeline.py, use its existing run_id.
    if run_id is None:
        run_id = f"MANUAL_{uuid4().hex[:12]}"

    # Check whether the CSV exists
    if not ENRICHED_FILE.exists():
        raise FileNotFoundError(
            f"Enriched file not found: {ENRICHED_FILE}"
        )

    # Read enriched CSV
    df = pd.read_csv(ENRICHED_FILE)

    if df.empty:
        raise ValueError("Enriched dataset is empty.")

    # --------------------------------------------------
    # 3. Check required columns
    # --------------------------------------------------

    required_columns = [
        "date", "symbol", "adj_close",
        "close", "high", "low", "open", "volume",
        "company_name", "sector", "exchange",
        "daily_price_change", "daily_change_pct",
        "daily_price_range", "trading_value"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    # Keep columns in a consistent order
    df = df[required_columns].copy()

    # --------------------------------------------------
    # 4. Data preparation
    # --------------------------------------------------

    df["date"] = pd.to_datetime(
        df["date"], errors="coerce"
    ).dt.date

    # Check critical fields
    if df["date"].isna().any():
        raise ValueError(
            "Invalid or missing stock dates found."
        )

    if df["symbol"].isna().any():
        raise ValueError(
            "Missing stock symbols found."
        )

    # Remove duplicate stock/date combinations
    # Keep the last available record
    df = df.drop_duplicates(
        subset=["symbol", "date"],
        keep="last"
    )

    # --------------------------------------------------
    # 5. Create target table if it does not exist
    # --------------------------------------------------

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS public.stock_market_data (
        date DATE NOT NULL,
        symbol VARCHAR(30) NOT NULL,
        adj_close DOUBLE PRECISION,
        close DOUBLE PRECISION,
        high DOUBLE PRECISION,
        low DOUBLE PRECISION,
        open DOUBLE PRECISION,
        volume BIGINT,
        company_name VARCHAR(150),
        sector VARCHAR(100),
        exchange VARCHAR(30),
        daily_price_change DOUBLE PRECISION,
        daily_change_pct DOUBLE PRECISION,
        daily_price_range DOUBLE PRECISION,
        trading_value DOUBLE PRECISION,
        PRIMARY KEY (symbol, date)
    );
    """

    with engine.begin() as connection:
        connection.execute(text(create_table_sql))

    # --------------------------------------------------
    # 6. Load temporary staging data
    # --------------------------------------------------

    print("\nLoading data into staging table...")

    df.to_sql(
        name="stock_market_data_staging",
        con=engine,
        schema="public",
        if_exists="replace",
        index=False,
        chunksize=1000,
        method="multi"
    )

    print("Staging data loaded successfully!")

    # --------------------------------------------------
    # 7. UPSERT SQL
    # --------------------------------------------------

    upsert_sql = """
    INSERT INTO public.stock_market_data (
        date, symbol, adj_close, close, high, low,
        open, volume, company_name, sector, exchange,
        daily_price_change, daily_change_pct,
        daily_price_range, trading_value
    )
    SELECT
        CAST(date AS DATE),
        symbol,
        adj_close,
        close,
        high,
        low,
        open,
        CAST(volume AS BIGINT),
        company_name,
        sector,
        exchange,
        daily_price_change,
        daily_change_pct,
        daily_price_range,
        trading_value
    FROM public.stock_market_data_staging

    ON CONFLICT (symbol, date)
    DO UPDATE SET
        adj_close = EXCLUDED.adj_close,
        close = EXCLUDED.close,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        open = EXCLUDED.open,
        volume = EXCLUDED.volume,
        company_name = EXCLUDED.company_name,
        sector = EXCLUDED.sector,
        exchange = EXCLUDED.exchange,
        daily_price_change = EXCLUDED.daily_price_change,
        daily_change_pct = EXCLUDED.daily_change_pct,
        daily_price_range = EXCLUDED.daily_price_range,
        trading_value = EXCLUDED.trading_value;
    """

    # --------------------------------------------------
    # 8. Data lineage SQL
    # --------------------------------------------------

    lineage_sql = """
    INSERT INTO public.etl_record_lineage (
        symbol,
        stock_date,
        run_id,
        source_system,
        source_file,
        ingested_at,
        processed_at,
        validation_status
    )
    SELECT
        symbol,
        CAST(date AS DATE),
        :run_id,
        'Yahoo Finance',
        :source_file,
        CURRENT_TIMESTAMP,
        CURRENT_TIMESTAMP,
        :validation_status
    FROM public.stock_market_data_staging;
    """

    # --------------------------------------------------
    # 9. Execute UPSERT and lineage in one transaction
    # --------------------------------------------------

    print("\nStarting database transaction...")

    with engine.begin() as connection:

        # Step 1: Load stock data
        connection.execute(text(upsert_sql))

        print("Stock market data loaded successfully!")

        # Step 2: Insert lineage records
        connection.execute(
            text(lineage_sql),
            {
                "run_id": run_id,
                "source_file": ENRICHED_FILE.name,
                "validation_status": validation_status
            }
        )

        print("Data lineage records saved successfully!")

        # Step 3: Drop temporary staging table
        connection.execute(
            text(
                "DROP TABLE public.stock_market_data_staging;"
            )
        )

        print("Temporary staging table dropped!")

        # Step 4: Get total stock records
        total_records = connection.execute(
            text(
                "SELECT COUNT(*) FROM public.stock_market_data;"
            )
        ).scalar_one()

        # Step 5: Get lineage records for current run
        lineage_records = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM public.etl_record_lineage
                WHERE run_id = :run_id;
            """),
            {"run_id": run_id}
        ).scalar_one()

    # --------------------------------------------------
    # 10. Return loading metrics
    # --------------------------------------------------

    loaded_records = len(df)

    print("\nData loading completed successfully!")

    print("Run ID:", run_id)
    print("Records processed in this load:", loaded_records)
    print("Total records in PostgreSQL:", total_records)
    print("Lineage records created:", lineage_records)

    return {
        "run_id": run_id,
        "loaded_records": loaded_records,
        "total_records": total_records,
        "lineage_records": lineage_records,
        "validation_status": validation_status
    }


# --------------------------------------------------
# 11. Allow independent execution
# --------------------------------------------------

if __name__ == "__main__":

    result = load_stock_data()

    print("\nLoading Result:")
    print(result)
