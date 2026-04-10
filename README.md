[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/Nvxy3054)
# ETL Pipeline — Amman Digital Market

## Overview

This ETL pipeline extracts data from a PostgreSQL database, transforms it into meaningful customer-level analytics, validates data quality, and loads the results into both a database table and a CSV file.

The goal is to convert raw transactional data into structured insights such as customer revenue, order behavior, and top product categories.


## Setup

1. Start PostgreSQL container:
   ```bash
   docker run -d --name postgres-m3-int \
     -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
     -e POSTGRES_DB=amman_market \
     -p 5432:5432 -v pgdata_m3_int:/var/lib/postgresql/data \
     postgres:15-alpine
   ```
2. Load schema and data using docker:
   ```bash
   docker exec -i postgres-m3-int psql -U postgres -d amman_market < schema.sql
   docker exec -i postgres-m3-int psql -U postgres -d amman_market < seed_data.sql

   ```
3. Install dependencies: `pip install -r requirements.txt`

## How to Run

```bash
python etl_pipeline.py
```

## Output

contains those field : 
-customer_id
-total_orders
-total_revenue
-avg_order_value
-top_category
-customer_name
-city 
#csv file path to check all data:
   output/customer_analytics.csv

## Quality Checks

-No null customer_id or customer_name
-total_revenue > 0
-No duplicate customer_id
-total_orders > 0
#If any check fails, the pipeline stops with an error.

---
## Summary
   This pipeline demonstrates a complete ETL workflow: extract, transform, validate, and load clean customer analytics data.

   
## License

This repository is provided for educational use only. See [LICENSE](LICENSE) for terms.

You may clone and modify this repository for personal learning and practice, and reference code you wrote here in your professional portfolio. Redistribution outside this course is not permitted.
