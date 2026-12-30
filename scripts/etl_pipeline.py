
from pathlib import Path
import pandas as pd
import sqlite3

# Project folders
BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
DB_DIR = BASE_DIR / "data" / "db"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
DB_DIR.mkdir(parents=True, exist_ok=True)

# Dataset names and database table names
DATASETS = {
    "01_fund_master.csv": "fund_master",
    "02_nav_history.csv": "nav_history",
    "03_aum_by_fund_house.csv": "aum_by_fund_house",
    "04_monthly_sip_inflows.csv": "monthly_sip_inflows",
    "05_category_inflows.csv": "category_inflows",
    "06_industry_folio_count.csv": "industry_folio_count",
    "07_scheme_performance.csv": "scheme_performance",
    "08_investor_transactions.csv": "investor_transactions",
    "09_portfolio_holdings.csv": "portfolio_holdings",
    "10_benchmark_indices.csv": "benchmark_indices"
}

DATE_COLUMNS = [
    "date", "transaction_date",
    "launch_date", "portfolio_date", "month"
]

database_path = DB_DIR / "mutual_fund_analytics.db"
quality_report = []

print("Starting Mutual Fund ETL Pipeline...")

with sqlite3.connect(database_path) as connection:

    for filename, table_name in DATASETS.items():

        matching_files = list(RAW_DIR.glob("*" + filename))

        if not matching_files:
            print(f"WARNING: {filename} not found.")
            continue

        file_path = matching_files[0]

        print(f"\nProcessing: {file_path.name}")

        # Extract
        df = pd.read_csv(file_path, low_memory=False)

        original_rows = len(df)

        # Transform column names
        df.columns = (
            df.columns.str.strip()
            .str.lower()
            .str.replace(" ", "_")
        )

        # Remove duplicate rows
        duplicate_count = int(df.duplicated().sum())
        df = df.drop_duplicates().copy()

        # Clean date columns
        for column in DATE_COLUMNS:
            if column in df.columns:
                df[column] = pd.to_datetime(
                    df[column], errors="coerce"
                )

        # Sort NAV history by fund and date
        if table_name == "nav_history":
            df = df.sort_values(
                ["amfi_code", "date"]
            ).reset_index(drop=True)

        # Load cleaned CSV
        output_path = PROCESSED_DIR / filename
        df.to_csv(output_path, index=False)

        # Load into SQLite
        df.to_sql(
            table_name,
            connection,
            if_exists="replace",
            index=False
        )

        quality_report.append({
            "dataset": table_name,
            "original_rows": original_rows,
            "cleaned_rows": len(df),
            "duplicates_removed": duplicate_count,
            "missing_values": int(df.isna().sum().sum())
        })

        print(f"Completed: {table_name}")
        print(f"Rows: {len(df)}")

# Save data quality report
report_df = pd.DataFrame(quality_report)
report_df.to_csv(
    PROCESSED_DIR / "data_quality_report.csv",
    index=False
)

print("\nETL PIPELINE COMPLETED!")
print(f"Database saved at: {database_path}")
print("Data quality report created.")
