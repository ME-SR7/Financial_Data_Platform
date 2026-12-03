
import pandas as pd
import numpy as np
from pathlib import Path


# --------------------------------------------------
# 1. Define project folder paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

INTEGRATED_FOLDER = BASE_DIR / "data" / "integrated"
ENRICHED_FOLDER = BASE_DIR / "data" / "enriched"

INTEGRATED_FOLDER.mkdir(parents=True, exist_ok=True)
ENRICHED_FOLDER.mkdir(parents=True, exist_ok=True)

INTEGRATED_FILE = (
    INTEGRATED_FOLDER / "integrated_stock_data.csv"
)

COMPANY_FILE = (
    ENRICHED_FOLDER / "company_master.csv"
)


# --------------------------------------------------
# 2. Enrich integrated stock data
# --------------------------------------------------

def enrich_stock_data():

    print("\nStarting data enrichment...")

    integrated_df = pd.read_csv(INTEGRATED_FILE)
    company_master_df = pd.read_csv(COMPANY_FILE)

    print("Integrated records:", len(integrated_df))
    print("Company master records:", len(company_master_df))

    # Check primary key uniqueness
    if company_master_df["symbol"].isna().any():
        raise ValueError("Missing symbols in company master.")

    if not company_master_df["symbol"].is_unique:
        raise ValueError("Duplicate symbols in company master.")

    # LEFT JOIN
    enriched_df = pd.merge(
        integrated_df,
        company_master_df,
        on="symbol",
        how="left",
        validate="many_to_one"
    )

    # Check unmatched companies
    unmatched_count = enriched_df["company_name"].isna().sum()

    print("\nUnmatched company records:", unmatched_count)

    if unmatched_count > 0:
        raise ValueError(
            "Some stock symbols do not match the company master."
        )

    # --------------------------------------------------
    # 3. Calculate financial metrics
    # --------------------------------------------------

    enriched_df["daily_price_change"] = (
        enriched_df["close"] - enriched_df["open"]
    )

    enriched_df["daily_change_pct"] = (
        (
            enriched_df["close"] - enriched_df["open"]
        )
        / enriched_df["open"].replace(0, np.nan)
    ) * 100

    enriched_df["daily_price_range"] = (
        enriched_df["high"] - enriched_df["low"]
    )

    enriched_df["trading_value"] = (
        enriched_df["close"] * enriched_df["volume"]
    )

    print("\nFinancial metrics calculated!")

    # --------------------------------------------------
    # 4. Save enriched dataset
    # --------------------------------------------------

    output_file = (
        ENRICHED_FOLDER / "enriched_stock_data.csv"
    )

    enriched_df.to_csv(
        output_file,
        index=False
    )

    print("\nEnrichment completed successfully!")
    print("Output file:", output_file)
    print("Final dataset shape:", enriched_df.shape)

    return enriched_df


# --------------------------------------------------
# 5. Allow independent execution
# --------------------------------------------------

if __name__ == "__main__":

    enrich_stock_data()
