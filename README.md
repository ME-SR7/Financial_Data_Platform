# Financial Data Intelligence & Quality Platform

An end-to-end financial data engineering project that collects, transforms, integrates, validates, and stores Indian stock market data using Python and PostgreSQL.

## 1. Project Overview

The Financial Data Intelligence & Quality Platform is designed to build an automated ETL pipeline for Indian stock market data.

The platform extracts historical daily stock market data, performs data cleaning and integration, enriches records with company information, validates data quality, and loads the final dataset into PostgreSQL.

The project focuses on reliable data processing, data quality monitoring, execution auditing, and record-level lineage tracking.

## 2. Technologies Used

- **Programming:** Python
- **Data Processing:** Pandas, NumPy
- **Data Source:** Yahoo Finance (yfinance)
- **Database:** PostgreSQL
- **Database Connectivity:** SQLAlchemy
- **Development Environment:** VS Code, Jupyter Notebook
- **Version Control:** Git and GitHub

## 3. Project Architecture

```text
Yahoo Finance
      |
      v
Data Ingestion
(fetch_stock_data.py)
      |
      v
Raw Data
      |
      v
Data Cleaning
(clean_stock_data.py)
      |
      v
Processed Data
      |
      v
Data Integration
(integrate_stock_data.py)
      |
      v
Integrated Data
      |
      v
Data Enrichment
(enrich_stock_data.py)
      |
      v
Data Validation
(validate_stock_data.py)
      |
      v
PostgreSQL Database
(load_stock_data.py)
      |
      +--------------------+
      |                    |
      v                    v
Stock Market Data     Audit & Lineage
                      Failure Tracking
```

## 4. ETL Pipeline Components

### Data Ingestion
- Extracts historical daily stock market data using Yahoo Finance.
- Supports multiple NSE-listed stocks.
- Stores downloaded files in the raw data directory.
- Uses run IDs to identify pipeline executions.
- Supports partial-success handling for failed downloads.

### Data Transformation
- Handles missing and inconsistent data.
- Cleans and standardizes stock market records.
- Separates valid and rejected records.

### Data Integration
- Combines processed stock data.
- Integrates historical and newly extracted records.
- Removes duplicate records using stock symbol and date.

### Data Enrichment
- Integrates stock data with company master information.
- Calculates daily price change, percentage change, price range, and trading value.

### Data Validation
Implements 12 validation checks, including:
- Missing dates and stock symbols.
- Duplicate records.
- Invalid prices and trading volumes.
- High-low and open-close range consistency.
- Missing company information.
- Calculation consistency checks.

### Database Loading
- Loads validated records into PostgreSQL.
- Uses staging tables and UPSERT operations.
- Prevents duplicate stock records using the symbol and date key.

### Audit, Lineage and Failure Tracking
- Maintains pipeline execution history.
- Tracks processed records using run IDs.
- Records ingestion failures separately.
- Tracks record-level processing history.

## 5. Database Tables

| Table | Purpose |
|---|---|
| stock_market_data | Stores final stock market records |
| etl_pipeline_audit | Stores pipeline execution details |
| etl_record_lineage | Tracks processed records |
| etl_ingestion_failures | Stores failed stock downloads |

## 6. Stocks Covered

The initial implementation covers:

- Reliance Industries (RELIANCE.NS)
- Tata Consultancy Services (TCS.NS)
- Infosys (INFY.NS)
- HDFC Bank (HDFCBANK.NS)
- ICICI Bank (ICICIBANK.NS)

## 7. Project Structure

```text
Financial_Data_Platform/
|
|-- data/
|   |-- raw/
|   |-- processed/
|   |-- integrated/
|   |-- enriched/
|   |-- rejected/
|
|-- logs/
|
|-- notebooks/
|   |-- 05_pipeline_review.ipynb
|
|-- src/
|   |-- ingestion/
|   |   |-- fetch_stock_data.py
|   |
|   |-- transformation/
|   |   |-- clean_stock_data.py
|   |
|   |-- integration/
|   |   |-- integrate_stock_data.py
|   |
|   |-- enrichment/
|   |   |-- enrich_stock_data.py
|   |
|   |-- validation/
|   |   |-- validate_stock_data.py
|   |
|   |-- database/
|   |   |-- db_connection.py
|   |   |-- load_stock_data.py
|   |   |-- audit_logger.py
|   |
|   |-- run_pipeline.py
|
|-- tests/
|-- .env
|-- .gitignore
|-- README.md
```

## 8. Installation and Setup

### Prerequisites

- Python 3.10 or above
- PostgreSQL
- Git

### Clone the repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd Financial_Data_Platform
```

### Create a virtual environment

```bash
python -m venv venv
```

Activate it on Windows:

```bash
venv\Scripts\activate
```

### Install dependencies

If your repository contains `requirements.txt`:

```bash
pip install -r requirements.txt
```

### Configure database connection

Create a `.env` file in the project root and configure your PostgreSQL connection using the environment variable names expected by `src/database/db_connection.py`.

Do not upload database passwords or other secrets to GitHub.

### Execute the pipeline

From the project root:

```bash
python -m src.run_pipeline
```

## 9. Current Project Results

- 5 NSE-listed stocks processed.
- 1,280 stock records stored in PostgreSQL.
- 256 historical records per stock.
- 12 out of 12 validation checks passed.
- 100% data quality score in the latest validation run.
- No duplicate `(symbol, date)` records found.
- Pipeline execution auditing implemented.
- Record-level lineage tracking implemented.
- Partial-success and ingestion failure logging implemented.

*Results represent the current local development and testing environment.*

## 10. Future Enhancements

- Incremental processing optimization.
- Apache Airflow orchestration and scheduling.
- AWS S3-based data storage.
- Cloud-based ETL deployment.
- Interactive financial analytics dashboard.
- Automated data quality alerts.

## 11. Learning Outcomes

Through this project, I explored practical data engineering concepts such as:

- ETL pipeline development.
- Data cleaning and integration.
- Incremental data extraction.
- Relational database design.
- PostgreSQL UPSERT operations.
- Data quality validation.
- Pipeline auditing and record lineage.
- Error handling and partial-success processing.

---

**Project:** Financial Data Intelligence & Quality Platform  
**Domain:** Financial Data Engineering  
**Primary Focus:** ETL, Data Quality, PostgreSQL and Python
