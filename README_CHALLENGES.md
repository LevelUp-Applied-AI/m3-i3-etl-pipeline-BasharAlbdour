# 🚀 Challenge Extensions

## 🧪 Tier 1 — Advanced Quality Checks and Reporting

### Outlier Detection
The pipeline includes statistical outlier detection at the customer level.  
Customers are flagged as outliers if their `total_revenue` exceeds:

mean(total_revenue) + 3 × standard deviation

An additional column `is_outlier` is added to the output dataset.

### Data Quality Report
A JSON report is generated at: `output/quality_report.json`
It contains:
- Total number of records processed
- Validation checks and their PASS/FAIL status
- Number of checks passed/failed
- List of outlier customers (ID and revenue)
- Timestamp of the ETL run

This provides transparency and traceability for data quality.

---

## ⚡ Tier 2 — Incremental ETL with Change Detection

### Incremental Processing
The pipeline supports incremental loading by processing only new data: `orders WHERE order_date > last_successful_run`


The last run timestamp is retrieved from the `etl_metadata` table.

### Metadata Tracking
A new table `etl_metadata` is used to track ETL runs:

| Column | Description |
|------|------------|
| run_id | Unique run identifier |
| start_time | ETL start time |
| end_time | ETL end time |
| rows_processed | Number of rows processed |
| status | success / failure |

### Full vs Incremental Comparison

| Aspect | Full Load | Incremental Load |
|-------|----------|-----------------|
| Data processed | All data | Only new data |
| Execution time | Slower | Faster |
| Complexity | Simple | More complex |
| Risk | Low | Requires tracking metadata |

### Observed Behavior
- First run: processes full dataset (~100 rows)
- Subsequent runs: process only new data
- If no new data exists → 0 rows processed (expected behavior)

---

## ⚙️ Tier 3 — ETL Framework with Configuration and Logging

### Configuration-Driven Design
The pipeline reads from a JSON configuration file:
`config.json
config_product.json`


The config controls:
- Source tables
- Filters
- Pipeline type (customer / product)
- Output destinations

This allows switching pipelines without modifying code.

---

### Logging System
All print statements were replaced with Python’s logging module:

- Timestamped logs
- Log levels (INFO)
- Structured output

Example: `2026-04-01 15:58:36 [INFO] Transforming...`


---

### Multiple Pipelines (Demonstration)

#### 1. Customer Analytics Pipeline
- Aggregates customer-level metrics
- Outputs:
  - total_orders
  - total_revenue
  - avg_order_value
  - top_category

#### 2. Product Analytics Pipeline
- Aggregates product-level metrics
- Outputs:
  - total_quantity
  - avg_quantity

Both pipelines use the same code but different configuration files.

---

### Design Goal Achieved

The system is fully extensible:

> Adding a new pipeline requires only creating a new config file — no changes to Python code.

This demonstrates a reusable ETL framework similar to real-world data engineering systems.

---