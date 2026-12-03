
import pandas as pd
from pathlib import Path


# --------------------------------------------------
# 1. Define project folder paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

PROCESSED_FOLDER = BASE_DIR / "data" / "processed"
INTEGRATED_FOLDER = BASE_DIR / "data" / "integrated"

INTEGRATED_FOLDER.mkdir(parents=True, exist_ok=True)

INTEGRATED_FILE = (
    INTEGRATED_FOLDER / "integrated_stock_data.csv"
)


# --------------------------------------------------
# 2. Incremental data integration
# --------------------------------------------------

def integrate_stock_data(run_id):

    print("\nStarting incremental data integration...")

    # Find valid CSV files from the current ingestion run
    files = sorted(
        PROCESSED_FOLDER.glob(f"*_{run_id}_valid.csv")
    )

    print("Current-run cleaned datasets:", len(files))

    if not files:
        raise FileNotFoundError(
            f"No valid CSV files found for run_id: {run_id}"
        )

    # --------------------------------------------------
    # 3. Read current-run datasets
    # --------------------------------------------------

    current_dataframes = []

    for file in files:

        df = pd.read_csv(file)

        print(file.name, ":", df.shape)

        current_dataframes.append(df)

    current_run_df = pd.concat(
        current_dataframes,
        ignore_index=True
    )

    # Standardize dates
    current_run_df["date"] = pd.to_datetime(
        current_run_df["date"],
        errors="coerce"
    )

    # Validate primary identification columns
    if current_run_df[["symbol", "date"]].isna().any().any():
        raise ValueError(
            "Missing symbol or date found in current-run data."
        )

    # --------------------------------------------------
    # 4. Load previously integrated historical data
    # --------------------------------------------------

    if INTEGRATED_FILE.exists():

        existing_df = pd.read_csv(INTEGRATED_FILE)

        existing_df["date"] = pd.to_datetime(
            existing_df["date"],
            errors="coerce"
        )

        print(
            "\nPreviously integrated records:",
            len(existing_df)
        )

    else:

        existing_df = pd.DataFrame()

        print("\nNo previous integrated dataset found.")
        print("Creating initial integrated dataset.")

    # --------------------------------------------------
    # 5. Combine historical and current-run data
    # --------------------------------------------------

    if not existing_df.empty:

        combined_df = pd.concat(
            [existing_df, current_run_df],
            ignore_index=True
        )

    else:

        combined_df = current_run_df.copy()

    print("\nRecords before duplicate removal:", len(combined_df))

    # --------------------------------------------------
    # 6. Remove duplicate stock-date combinations
    # --------------------------------------------------

    combined_df = combined_df.drop_duplicates(
        subset=["symbol", "date"],
        keep="last"
    )

    # Sort records
    combined_df = combined_df.sort_values(
        by=["symbol", "date"]
    ).reset_index(drop=True)

    # Final duplicate check
    duplicate_count = combined_df.duplicated(
        subset=["symbol", "date"]
    ).sum()

    if duplicate_count > 0:
        raise ValueError(
            "Duplicate stock-date records found."
        )

    # --------------------------------------------------
    # 7. Display integration summary
    # --------------------------------------------------

    print("\nIncremental Integration Summary")
    print("--------------------------------")

    print("Previous records:", len(existing_df))
    print("Current-run records:", len(current_run_df))
    print("Final integrated records:", len(combined_df))

    print("\nStock-wise record counts:")
    print(combined_df["symbol"].value_counts())

    print("\nDuplicate records:", duplicate_count)

    # --------------------------------------------------
    # 8. Save updated integrated dataset
    # --------------------------------------------------

    combined_df.to_csv(
        INTEGRATED_FILE,
        index=False
    )

    print("\nIntegrated dataset updated successfully!")
    print("Output file:", INTEGRATED_FILE)

    return combined_df


# --------------------------------------------------
# 9. Allow independent execution
# --------------------------------------------------

if __name__ == "__main__":

    run_id = input(
        "Enter the ingestion run_id: "
    ).strip()

    integrate_stock_data(run_id)
