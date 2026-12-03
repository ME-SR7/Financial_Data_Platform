
import pandas as pd
import numpy as np
from pathlib import Path


# ==================================================
# 1. DEFINE PROJECT FOLDER PATHS
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[2]

RAW_FOLDER = BASE_DIR / "data" / "raw"
PROCESSED_FOLDER = BASE_DIR / "data" / "processed"
REJECTED_FOLDER = BASE_DIR / "data" / "rejected"

# Create folders if they do not exist
RAW_FOLDER.mkdir(parents=True, exist_ok=True)
PROCESSED_FOLDER.mkdir(parents=True, exist_ok=True)
REJECTED_FOLDER.mkdir(parents=True, exist_ok=True)


# ==================================================
# 2. CLEAN AN INDIVIDUAL STOCK CSV FILE
# ==================================================

def clean_stock_data(file, run_id):

    file = Path(file)

    # Extract stock symbol from filename
    symbol = file.name.split("_")[0]

    print(f"\nProcessing: {symbol}")

    # Read Yahoo Finance CSV
    df = pd.read_csv(
        file,
        header=[0, 1],
        index_col=0,
        skiprows=[2]
    )

    # Correct MultiIndex columns
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)

    df.columns.name = None

    # Standardize column names
    df.columns = (
        df.columns
        .str.strip()
        .str.lower()
        .str.replace(" ", "_", regex=False)
    )

    # Convert index into date column
    df = df.rename_axis("date").reset_index()

    # Convert date
    df["date"] = pd.to_datetime(
        df["date"],
        errors="coerce"
    )

    # Convert numeric columns
    numeric_columns = [
        "adj_close",
        "close",
        "high",
        "low",
        "open",
        "volume"
    ]

    for column in numeric_columns:

        if column in df.columns:

            df[column] = pd.to_numeric(
                df[column],
                errors="coerce"
            )

    # Check required columns
    required_columns = [
        "date", "open", "high",
        "low", "close", "volume"
    ]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Add stock symbol
    df["symbol"] = symbol

    # ==================================================
    # DATA LINEAGE: ADD SOURCE METADATA
    # ==================================================

    # Original raw CSV filename
    df["source_file"] = file.name

    # ETL execution identifier
    df["run_id"] = run_id

    # Record when this data was processed
    df["processed_at"] = pd.Timestamp.now(tz="UTC")

    # ==================================================
    # DUPLICATE AND DATA QUALITY CHECKS
    # ==================================================

    # Identify duplicate records
    duplicate_mask = df.duplicated(
        subset=["symbol", "date"],
        keep="first"
    )

    # Identify invalid records
    invalid_mask = (
        df[
            [
                "symbol", "date", "open",
                "high", "low", "close", "volume"
            ]
        ].isna().any(axis=1)
        |
        (df["open"] <= 0)
        |
        (df["close"] <= 0)
        |
        (df["high"] <= 0)
        |
        (df["low"] <= 0)
        |
        (df["high"] < df["low"])
        |
        (df["volume"] < 0)
    )

    # Separate valid and rejected records
    rejected_mask = duplicate_mask | invalid_mask

    valid_records = df.loc[
        ~rejected_mask
    ].copy()

    invalid_records = df.loc[
        rejected_mask
    ].copy()

    # Add rejection reason
    invalid_records["rejection_reason"] = np.select(
        [
            duplicate_mask.loc[rejected_mask],
            invalid_mask.loc[rejected_mask]
        ],
        [
            "Duplicate symbol and date",
            "Failed data validation"
        ],
        default="Unknown"
    )

    # ==================================================
    # SAVE VALID RECORDS
    # ==================================================

    valid_path = (
        PROCESSED_FOLDER /
        f"{file.stem}_valid.csv"
    )

    valid_records.to_csv(
        valid_path,
        index=False
    )

    # ==================================================
    # SAVE REJECTED RECORDS
    # ==================================================

    rejected_path = (
        REJECTED_FOLDER /
        f"{file.stem}_rejected.csv"
    )

    invalid_records.to_csv(
        rejected_path,
        index=False
    )

    # ==================================================
    # DISPLAY SUMMARY
    # ==================================================

    print("Total records:", len(df))
    print("Valid records:", len(valid_records))
    print("Rejected records:", len(invalid_records))

    return {
        "symbol": symbol,
        "source_file": file.name,
        "run_id": run_id,
        "total_records": len(df),
        "valid_records": len(valid_records),
        "rejected_records": len(invalid_records)
    }


# ==================================================
# 3. CLEAN ALL STOCK FILES FOR ONE ETL RUN
# ==================================================

def clean_all_stock_data(run_id):

    # Find files belonging to this ingestion run
    files = sorted(
        RAW_FOLDER.glob(f"*_{run_id}.csv")
    )

    print("\nTotal raw files found:", len(files))

    if not files:

        raise FileNotFoundError(
            f"No raw files found for run_id: {run_id}"
        )

    processing_results = []
    failed_files = []

    # Process each stock CSV
    for file in files:

        try:

            result = clean_stock_data(file, run_id)

            processing_results.append(result)

        except Exception as error:

            print(
                f"Failed to process {file.name}: {error}"
            )

            failed_files.append(file.name)

    # Create processing summary
    summary_df = pd.DataFrame(
        processing_results
    )

    # Save processing summary
    summary_file = (
        PROCESSED_FOLDER /
        f"processing_summary_{run_id}.csv"
    )

    summary_df.to_csv(
        summary_file,
        index=False
    )

    # Display final summary
    print("\n========== CLEANING SUMMARY ==========")

    print("Files found:", len(files))

    print(
        "Successfully cleaned:",
        len(processing_results)
    )

    print(
        "Failed files:",
        len(failed_files)
    )

    print("\n", summary_df)

    if not processing_results:

        raise RuntimeError(
            "No stock files were cleaned successfully."
        )

    print("\nData cleaning completed successfully!")

    return summary_df


# ==================================================
# 4. ALLOW INDEPENDENT EXECUTION
# ==================================================

if __name__ == "__main__":

    run_id = input(
        "Enter the ingestion run_id: "
    ).strip()

    clean_all_stock_data(run_id)
