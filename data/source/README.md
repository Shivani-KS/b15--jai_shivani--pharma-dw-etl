# Commercial Pharma – HCP Territory Realignment & Rx Revenue Attribution

## 1. Project Overview

This project implements an end-to-end ETL pipeline for a commercial pharmaceutical data warehouse.

The objective is to integrate Healthcare Professional (HCP) master data, pharmaceutical product information and prescription sales transactions into a structured dimensional data warehouse.

The pipeline handles data cleansing, deduplication, incremental loading, Slowly Changing Dimension Type 2 (SCD Type 2), surrogate key generation and fact table loading.

It also performs data quality checks to ensure data accuracy, consistency and referential integrity.

## 2. Business Objectives

- Maintain accurate and consistent Healthcare Professional master data.
- Track HCP territory realignments and historical changes using SCD Type 2.
- Maintain a centralized pharmaceutical product dimension.
- Attribute prescription transactions to the correct HCP and product records.
- Calculate gross sales, discounts and net sales.
- Handle missing HCP references using an unknown dimension member.
- Validate the quality and integrity of the loaded data.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | ETL development and orchestration |
| Pandas | Data reading, cleansing and transformation |
| MySQL | Target data warehouse |
| MySQL Connector/Python | Database connectivity |
| SQL | DDL, DML and data quality testing |
| VS Code | Development environment |
| Git and GitHub | Version control and project management |

## 4. Project Structure

```text
dataeng_pharma/
│
├── data/
│   └── source/
│       ├── src_hcp_master_day1.csv
│       ├── src_hcp_master_day2.csv
│       ├── src_product_master.csv
│       └── src_rx_sales.csv
│
├── Diagrams/
│   ├── LDM.mdj
│   ├── LDM.png
│   ├── PDM.mdj
│   └── PDM.png
│
├── logs/
│
├── sql/
│   ├── create_tables.sql
│   ├── seed_data.sql
│   │
│   └── tests/
│       ├── dimension_tests.sql
│       └── fact_tests.sql
│
├── src/
│   ├── cleaning.py
│   ├── db_connector.py
│   ├── etl_dim_hcp.py
│   ├── etl_dim_hcp_incremental.py
│   ├── etl_dim_product.py
│   └── etl_fact_sales.py
│
├── config.ini
├── run_sql_tests.py
├── testing.py
└── README.md
```

## 5. Data Warehouse Design

The project follows a dimensional modelling approach consisting of two dimension tables and one fact table.

### 5.1 Dim_HCP

Stores Healthcare Professional information.

Key attributes:

- hcp_sk – Surrogate primary key.
- hcp_id – Natural business key.
- npi – National Provider Identifier.
- full_name – HCP name.
- specialty – Medical specialty.
- clinic_city – Clinic location.
- territory_code – Assigned sales territory.
- tier – HCP classification.
- email – Contact information.
- eff_start_date – Start of record validity.
- eff_end_date – End of record validity.
- is_current – Indicates whether the record is active.
- created_date – Record creation timestamp.
- modified_date – Last modification timestamp.

### 5.2 Dim_Product

Stores pharmaceutical product information.

Key attributes:

- product_sk – Surrogate primary key.
- product_id – Natural product identifier.
- brand_name – Product brand.
- therapeutic_area – Therapeutic classification.
- unit_price – Product unit price.
- rebate_pct – Commercial rebate percentage.
- launch_date – Product launch date.
- launch_year – Year extracted from launch date.

### 5.3 Fact_Rx_Sales

Stores prescription sales transactions.

Key attributes:

- rx_id – Prescription transaction identifier.
- rx_date – Prescription date.
- hcp_sk – Foreign key referencing Dim_HCP.
- product_sk – Foreign key referencing Dim_Product.
- trx_qty – Total prescription quantity.
- nrx_qty – New prescription quantity.
- gross_sales_amt – Gross sales amount.
- discount_amt – Discount amount.
- net_sales_amt – Net sales amount.
- nrx_pct – New prescription percentage.

## 6. ETL Implementation Workflow

### Step 1: Database and Table Creation

- Establish the MySQL database.
- Execute the DDL statements from `create_tables.sql`.
- Create Dim_HCP, Dim_Product and Fact_Rx_Sales.
- Execute `seed_data.sql` to insert the reserved unknown HCP record.

### Step 2: HCP Baseline Loading

Script: `src/etl_dim_hcp.py`

- Read HCP Day 1 source data.
- Clean and standardize HCP attributes.
- Remove duplicate HCP records.
- Retain the latest record based on modified_date.
- Apply default values for missing or invalid attributes.
- Generate surrogate keys.
- Load the cleaned records into Dim_HCP.

### Step 3: HCP Incremental Loading and SCD Type 2

Script: `src/etl_dim_hcp_incremental.py`

- Read HCP Day 2 source data.
- Identify new and modified HCP records.
- Compare incoming records with existing dimension records.
- Insert new HCPs.
- Identify changes in existing HCP attributes.
- Expire the previous record when a tracked change occurs.
- Insert a new version with updated information.
- Maintain historical records without overwriting them.

SCD Type 2 validity rules:

- Old record: `is_current = FALSE`
- New record: `is_current = TRUE`
- Old record end date: `2026-12-05 23:59:59`
- New record start date: `2026-12-06 00:00:00`

### Step 4: Product Dimension Loading

Script: `src/etl_dim_product.py`

- Read product master data.
- Clean product identifiers and brand names.
- Standardize therapeutic areas.
- Validate unit prices.
- Replace missing rebate percentages with zero.
- Derive launch_year from launch_date.
- Insert new products or update existing products using SCD Type 1 logic.

### Step 5: Fact Sales Loading

Script: `src/etl_fact_sales.py`

- Read prescription sales transactions.
- Validate transaction identifiers, dates and quantities.
- Retrieve product surrogate keys.
- Perform point-in-time HCP surrogate key lookups.
- Assign hcp_sk = -1 when the HCP reference is unavailable.
- Calculate sales measures.
- Insert new transactions into Fact_Rx_Sales.
- Skip transactions that have already been loaded.

### Financial Calculations

**Gross Sales**

`gross_sales_amt = trx_qty × unit_price`

**Discount Amount**

`discount_amt = gross_sales_amt × rebate_pct / 100`

**Net Sales**

`net_sales_amt = gross_sales_amt − discount_amt`

**NRx Percentage**

`nrx_pct = (nrx_qty / trx_qty) × 100`

## 7. Data Quality and ETL Testing

SQL testing scripts are available under `sql/tests/`.

### Dimension Testing

Script: `dimension_tests.sql`

Tests include:

- Row count validation.
- HCP grouping and stratification by territory and current status.
- Duplicate active HCP key validation.
- Random record spot checks.
- NULL and blank value checks.
- Email format validation.
- Product data quality checks.

### Fact Testing

Script: `fact_tests.sql`

Tests include:

- Revenue stratification.
- Referential integrity validation.
- HCP historical attribution checks.
- Unknown HCP handling.

### Execute SQL Tests

```bash
python run_sql_tests.py
```

## 8. Execution Instructions

### Prerequisites

Install Python and MySQL Server. Install the required Python packages:

```bash
pip install pandas mysql-connector-python
```

### Configure Database Connection

Update `config.ini` with the appropriate database connection details.

Do not commit database passwords or other credentials to GitHub.

### Execution Sequence

Run the scripts from the project root directory.

**1. Create database tables and seed the unknown HCP record.**

Execute:

- `sql/create_tables.sql`
- `sql/seed_data.sql`

**2. Load HCP baseline data.**

```bash
python -m src.etl_dim_hcp
```

**3. Load incremental HCP data and apply SCD Type 2.**

```bash
python -m src.etl_dim_hcp_incremental
```

**4. Load product dimension data.**

```bash
python -m src.etl_dim_product
```

**5. Load prescription sales data.**

```bash
python -m src.etl_fact_sales
```

**6. Execute SQL data quality tests.**

```bash
python run_sql_tests.py
```

Note: Run the baseline and incremental loads in the correct order. Avoid rerunning baseline loads against an already populated database without resetting or preparing the data, as this can affect the test scenario.

## 9. Validation Results

The following results were observed during the project validation.

| Validation | Observed Result |
|---|---:|
| Total HCP dimension records | 14 |
| Total product dimension records | 5 |
| Total fact transactions | 11 |
| Duplicate active HCP records | 0 |
| Unknown HCP transaction RX-1011 | hcp_sk = -1 |

### SCD Type 2 Validation

HCP-001 was validated using two prescription transactions.

| Transaction | Prescription Date | Territory | Tier |
|---|---|---|---|
| RX-1001 | 2026-12-01 | SOUTH-T1 | Gold |
| RX-1009 | 2026-12-06 | SOUTH-T3 | Platinum |

The fact table correctly references different HCP surrogate keys for the two transactions, demonstrating historical point-in-time attribution.

### Unknown HCP Validation

Transaction RX-1011 references an HCP that does not exist in the HCP master data.

The pipeline assigns:

`hcp_sk = -1`

This ensures that the transaction can be retained without breaking the HCP dimension relationship.

## 10. Logging and Error Handling

The ETL scripts use Python logging to capture pipeline execution information.

Logs are stored in the `logs/` directory.

Logging captures:

- ETL execution start and completion.
- Source record counts.
- Data validation activities.
- Database operations.
- Errors and exceptions.
- Transaction failures and rollbacks.

## 11. Conclusion

The project demonstrates the implementation of a commercial pharmaceutical data warehouse ETL pipeline using Python, Pandas, MySQL and SQL.

It integrates HCP, product and prescription sales data while maintaining historical HCP changes through SCD Type 2.

The implementation also demonstrates incremental data loading, surrogate key management, revenue calculations, unknown member handling and SQL-based data quality validation.

The resulting dimensional model supports historical territory analysis, product-level sales reporting and prescription revenue attribution.