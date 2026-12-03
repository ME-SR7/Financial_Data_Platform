
import pandas as pd
import numpy as np
from pathlib import Path


# --------------------------------------------------
# 1. Define project folder paths
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

ENRICHED_FOLDER = BASE_DIR / "data" / "enriched"

ENRICHED_FILE = (
    ENRICHED_FOLDER / "enriched_stock_data.csv"
)

VALIDATION_FILE = (
    ENRICHED_FOLDER / "validation_summary.csv"
)


# --------------------------------------------------
# 2. Validate enriched stock dataset
# --------------------------------------------------

def validate_stock_data():

    print("\nStarting data validation...")

    if not ENRICHED_FILE.exists():
        raise FileNotFoundError(
            f"Enriched dataset not found: {ENRICHED_FILE}"
        )

    df = pd.read_csv(ENRICHED_FILE)

    print("Dataset shape:", df.shape)

    required_columns = [
        "date", "symbol", "open", "high", "low",
        "close", "volume", "company_name", "sector",
        "exchange", "daily_price_change",
        "daily_change_pct", "daily_price_range",
        "trading_value"
    ]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # --------------------------------------------------
    # 3. Convert data types
    # --------------------------------------------------

    df["date"] = pd.to_datetime(
        df["date"],
        errors="coerce"
    )

    numeric_columns = [
        "open", "high", "low", "close", "volume",
        "daily_price_change", "daily_change_pct",
        "daily_price_range", "trading_value"
    ]

    for column in numeric_columns:

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    # --------------------------------------------------
    # 4. Perform validation checks
    # --------------------------------------------------

    total_records = len(df)

    # Completeness checks
    total_missing_values = int(
        df[required_columns].isna().sum().sum()
    )

    missing_dates = int(df["date"].isna().sum())

    missing_symbols = int(
        df["symbol"].isna().sum()
    )

    missing_company_names = int(
        df["company_name"].isna().sum()
    )

    # Uniqueness check
    duplicate_count = int(
        df.duplicated(
            subset=["symbol", "date"]
        ).sum()
    )

    # Validity checks
    invalid_prices = int(
        (
            (df["open"] <= 0) |
            (df["high"] <= 0) |
            (df["low"] <= 0) |
            (df["close"] <= 0)
        ).sum()
    )

    negative_volume = int(
        (df["volume"] < 0).sum()
    )

    invalid_high_low = int(
        (df["high"] < df["low"]).sum()
    )

    # Open and close must be within daily price range
    invalid_open_close_range = int(
        (
            (df["open"] > df["high"]) |
            (df["open"] < df["low"]) |
            (df["close"] > df["high"]) |
            (df["close"] < df["low"])
        ).sum()
    )

    # --------------------------------------------------
    # 5. Financial calculation checks
    # --------------------------------------------------

    expected_price_change = (
        df["close"] - df["open"]
    )

    expected_price_range = (
        df["high"] - df["low"]
    )

    expected_change_pct = (
        (
            df["close"] - df["open"]
        )
        / df["open"].replace(0, np.nan)
    ) * 100

    expected_trading_value = (
        df["close"] * df["volume"]
    )

    price_change_matches = bool(
        np.isclose(
            df["daily_price_change"],
            expected_price_change,
            equal_nan=True
        ).all()
    )

    price_range_matches = bool(
        np.isclose(
            df["daily_price_range"],
            expected_price_range,
            equal_nan=True
        ).all()
    )

    percentage_matches = bool(
        np.isclose(
            df["daily_change_pct"],
            expected_change_pct,
            equal_nan=True
        ).all()
    )

    trading_value_matches = bool(
        np.isclose(
            df["trading_value"],
            expected_trading_value,
            equal_nan=True
        ).all()
    )

    # --------------------------------------------------
    # 6. Create validation report
    # --------------------------------------------------

    checks = {
        "total_records": total_records,
        "total_missing_values": total_missing_values,
        "missing_dates": missing_dates,
        "missing_symbols": missing_symbols,
        "duplicate_records": duplicate_count,
        "invalid_prices": invalid_prices,
        "invalid_high_low": invalid_high_low,
        "invalid_open_close_range": invalid_open_close_range,
        "negative_volume": negative_volume,
        "missing_company_names": missing_company_names,
        "price_change_matches": price_change_matches,
        "price_range_matches": price_range_matches,
        "percentage_matches": percentage_matches,
        "trading_value_matches": trading_value_matches
    }

    validation_df = pd.DataFrame(
        checks.items(),
        columns=["validation_check", "result"]
    )

    # --------------------------------------------------
    # 7. Calculate data quality score
    # --------------------------------------------------

    quality_checks = {
        "missing_dates": missing_dates == 0,
        "missing_symbols": missing_symbols == 0,
        "duplicate_records": duplicate_count == 0,
        "invalid_prices": invalid_prices == 0,
        "invalid_high_low": invalid_high_low == 0,
        "invalid_open_close_range": invalid_open_close_range == 0,
        "negative_volume": negative_volume == 0,
        "missing_company_names": missing_company_names == 0,
        "price_change_matches": price_change_matches,
        "price_range_matches": price_range_matches,
        "percentage_matches": percentage_matches,
        "trading_value_matches": trading_value_matches
    }

    total_checks = len(quality_checks)

    passed_checks = sum(quality_checks.values())

    quality_score = (
        passed_checks / total_checks * 100
        if total_checks > 0 else 0
    )

    validation_status = (
        "PASS"
        if passed_checks == total_checks
        else "FAIL"
    )

    # Add overall results
    overall_results = pd.DataFrame([
        {
            "validation_check": "passed_checks",
            "result": passed_checks
        },
        {
            "validation_check": "total_checks",
            "result": total_checks
        },
        {
            "validation_check": "data_quality_score",
            "result": round(quality_score, 2)
        },
        {
            "validation_check": "validation_status",
            "result": validation_status
        }
    ])

    validation_df = pd.concat(
        [validation_df, overall_results],
        ignore_index=True
    )

    # --------------------------------------------------
    # 8. Save validation report
    # --------------------------------------------------

    validation_df.to_csv(
        VALIDATION_FILE,
        index=False
    )

    print("\nValidation Summary:")
    print(validation_df.to_string(index=False))

    print("\nData Quality Score:", round(quality_score, 2), "%")

    print("Validation Status:", validation_status)

    print("\nValidation report saved:")
    print(VALIDATION_FILE)

    return validation_df


# --------------------------------------------------
# 9. Allow independent execution
# --------------------------------------------------

if __name__ == "__main__":

    validate_stock_data()
