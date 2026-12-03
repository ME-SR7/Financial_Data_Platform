
from pathlib import Path
from datetime import datetime, timezone, timedelta

import pandas as pd
import yfinance as yf


# --------------------------------------------------
# 1. Define project folder paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

RAW_DIR = BASE_DIR / "data" / "raw"

INTEGRATED_FILE = (
    BASE_DIR / "data" / "integrated" / "integrated_stock_data.csv"
)

RAW_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. Fetch stock market data
# --------------------------------------------------

def fetch_stock_data():

    symbols = [
        "RELIANCE.NS",
        "TCS.NS",
        "INFY.NS",
        "HDFCBANK.NS",
        "ICICIBANK.NS"
    ]

    # Unique ingestion run ID
    run_id = datetime.now(timezone.utc).strftime(
     "%Y%m%dT%H%M%S%fZ")
    

    # End date is exclusive in yfinance
    end_date = (
        datetime.now(timezone.utc).date() + timedelta(days=1)
    ).isoformat()

    successful_downloads = 0

    # Stocks with technical download errors
    failed_downloads = []

    # Stocks for which no new data was returned
    no_data_symbols = []

    # --------------------------------------------------
    # 3. Load existing integrated data
    # --------------------------------------------------

    if INTEGRATED_FILE.exists():

        existing_df = pd.read_csv(INTEGRATED_FILE)

        existing_df["date"] = pd.to_datetime(
            existing_df["date"],
            errors="coerce"
        )

        print("\nExisting integrated dataset found.")

    else:

        existing_df = pd.DataFrame()

        print("\nFirst execution: Initial historical download.")

    # --------------------------------------------------
    # 4. Download each stock
    # --------------------------------------------------

    for symbol in symbols:

        try:

            print(f"\nDownloading {symbol}...")

            # Determine download start date
            if (
                not existing_df.empty
                and "symbol" in existing_df.columns
                and "date" in existing_df.columns
                and (existing_df["symbol"] == symbol).any()
            ):

                latest_date = existing_df.loc[
                    existing_df["symbol"] == symbol,
                    "date"
                ].max()

                if pd.isna(latest_date):

                    start_date = (
                        datetime.now(timezone.utc).date()
                        - timedelta(days=365)
                    ).isoformat()

                else:

                    # Re-download latest available date
                    start_date = latest_date.strftime("%Y-%m-%d")

                print("Incremental start date:", start_date)

            else:

                # Initial historical download
                start_date = (
                    datetime.now(timezone.utc).date()
                    - timedelta(days=365)
                ).isoformat()

                print("Initial historical download.")

            # Download data
            df = yf.download(
                symbol,
                start=start_date,
                end=end_date,
                interval="1d",
                auto_adjust=False,
                progress=False
            )

            # ------------------------------------------
            # 4A. Handle empty data
            # ------------------------------------------

            if df.empty:

                print(f"No new data available for {symbol}.")

                no_data_symbols.append(symbol)

                continue

            # ------------------------------------------
            # 4B. Save raw data
            # ------------------------------------------

            filename = f"{symbol}_{run_id}.csv"

            filepath = RAW_DIR / filename

            df.to_csv(filepath)

            successful_downloads += 1

            print("Saved successfully:", filepath)
            print("Downloaded records:", len(df))

        except Exception as error:

            print(f"Download failed for {symbol}: {error}")

            failed_downloads.append({
                "symbol": symbol,
                "error": str(error)
            })

    # --------------------------------------------------
    # 5. Determine ingestion status
    # --------------------------------------------------

    if successful_downloads > 0 and failed_downloads:

        ingestion_status = "PARTIAL_SUCCESS"

    elif successful_downloads > 0:

        ingestion_status = "SUCCESS"

    elif failed_downloads:

        ingestion_status = "FAILED"

    else:

        ingestion_status = "NO_NEW_DATA"

    # --------------------------------------------------
    # 6. Ingestion summary
    # --------------------------------------------------

    print("\nIngestion Summary")
    print("-----------------")

    print("Run ID:", run_id)

    print("Status:", ingestion_status)

    print("Successful downloads:", successful_downloads)

    print("No new data:", len(no_data_symbols))

    print("Failed downloads:", len(failed_downloads))

    if no_data_symbols:

        print("\nStocks without new data:")

        for symbol in no_data_symbols:
            print("-", symbol)

    if failed_downloads:

        print("\nFailed stocks:")

        for item in failed_downloads:
            print("-", item["symbol"], ":", item["error"])

    # --------------------------------------------------
    # 7. Return ingestion results
    # --------------------------------------------------

    return {
        "run_id": run_id,
        "status": ingestion_status,
        "successful_downloads": successful_downloads,
        "no_data_symbols": no_data_symbols,
        "failed_downloads": failed_downloads
    }


# --------------------------------------------------
# 8. Allow independent execution
# --------------------------------------------------

if __name__ == "__main__":

    result = fetch_stock_data()

    print("\nFinal Ingestion Result:")
    print(result)
