"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""

from sqlalchemy import create_engine
import pandas as pd
import os
import json
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)


def load_config(path="config.json"):
    default_config = {
        "pipeline": "customer",
        "tables": {
            "customers": "customers",
            "products": "products",
            "orders": "orders",
            "order_items": "order_items",
        },
        "filters": {"exclude_status": "cancelled", "max_quantity": 100},
        "output": {
            "table": "customer_analytics",
            "csv": "output/customer_analytics.csv",
        },
    }

    if not os.path.exists(path):
        with open(path, "w") as f:
            json.dump(default_config, f, indent=4)
        return default_config

    with open(path) as f:
        return json.load(f)


def get_last_run(engine):
    try:
        df = pd.read_sql(
            "SELECT MAX(end_time) AS last_run FROM etl_metadata WHERE status='success'",
            engine,
        )
        return df["last_run"][0]
    except:
        return None


def log_run(engine, start_time, end_time, rows, status):
    try:
        df = pd.DataFrame(
            [
                {
                    "start_time": start_time,
                    "end_time": end_time,
                    "rows_processed": rows,
                    "status": status,
                }
            ]
        )
        df.to_sql("etl_metadata", engine, if_exists="append", index=False)
    except:
        logging.warning("Could not log metadata")


def extract(engine, last_run=None, config=None):
    customers = pd.read_sql(f"SELECT * FROM {config['tables']['customers']}", engine)
    products = pd.read_sql(f"SELECT * FROM {config['tables']['products']}", engine)

    if last_run:
        orders = pd.read_sql(
            f"SELECT * FROM {config['tables']['orders']} WHERE order_date > '{last_run}'",
            engine,
        )
    else:
        orders = pd.read_sql(f"SELECT * FROM {config['tables']['orders']}", engine)

    order_items = pd.read_sql(
        f"SELECT * FROM {config['tables']['order_items']}", engine
    )

    return {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
    }


def transform(data_dict, config=None):

    # default config for tests
    if config is None:
        config = {
            "pipeline": "customer",
            "filters": {"exclude_status": "cancelled", "max_quantity": 100},
        }

    if config["pipeline"] == "product":
        df = data_dict["order_items"].merge(data_dict["products"], on="product_id")

        summary = (
            df.groupby("product_id")
            .agg(
                total_quantity=("quantity", "sum"),
                avg_quantity=("quantity", "mean"),
            )
            .reset_index()
        )

        return summary

    customers = data_dict["customers"]
    products = data_dict["products"]
    orders = data_dict["orders"]
    order_items = data_dict["order_items"]

    df = orders.merge(order_items, on="order_id")
    df = df.merge(products, on="product_id")
    df = df.merge(customers, on="customer_id")

    df["line_total"] = df["quantity"] * df["unit_price"]

    df = df[df["status"] != config["filters"]["exclude_status"]]
    df = df[df["quantity"] <= config["filters"]["max_quantity"]]

    if df.empty:
        return pd.DataFrame()

    total_orders = df.groupby("customer_id")["order_id"].nunique()
    total_revenue = df.groupby("customer_id")["line_total"].sum()
    avg_order_value = total_revenue / total_orders

    category_rev = (
        df.groupby(["customer_id", "category"])["line_total"].sum().reset_index()
    )

    top_category = (
        category_rev.sort_values(["customer_id", "line_total"], ascending=[True, False])
        .drop_duplicates("customer_id")
        .set_index("customer_id")["category"]
    )

    summary = pd.DataFrame(
        {
            "total_orders": total_orders,
            "total_revenue": total_revenue,
            "avg_order_value": avg_order_value,
            "top_category": top_category,
        }
    ).reset_index()

    summary = summary.merge(
        customers[["customer_id", "customer_name", "city"]], on="customer_id"
    )

    mean_rev = summary["total_revenue"].mean()
    std_rev = summary["total_revenue"].std()

    summary["is_outlier"] = summary["total_revenue"] > (mean_rev + 3 * std_rev)

    return summary


def validate(df, config=None):

    if config is None:
        config = {"pipeline": "customer"}

    checks = {}

    if config["pipeline"] == "customer":
        checks["no_null_ids_names"] = (
            df["customer_id"].isna().sum() == 0
            and df["customer_name"].isna().sum() == 0
        )

        checks["positive_revenue"] = (df["total_revenue"] > 0).all()
        checks["no_duplicates"] = df["customer_id"].is_unique
        checks["positive_orders"] = (df["total_orders"] > 0).all()

    elif config["pipeline"] == "product":
        checks["no_null_product_id"] = df["product_id"].isna().sum() == 0
        checks["no_duplicates"] = df["product_id"].is_unique
        checks["positive_quantity"] = (df["total_quantity"] >= 0).all()

    checks["not_empty"] = len(df) > 0

    for check, passed in checks.items():
        logging.info(f"[{'PASS' if passed else 'FAIL'}] {check}")

    if not all(v for k, v in checks.items() if k != "not_empty"):
        raise ValueError("Data quality checks failed")

    return checks


def generate_quality_report(df, checks):
    clean_checks = {k: bool(v) for k, v in checks.items()}

    report = {
        "total_records": int(len(df)),
        "checks": clean_checks,
        "checks_passed": int(sum(clean_checks.values())),
        "checks_failed": int(len(clean_checks) - sum(clean_checks.values())),
        "outliers": (
            df[df.get("is_outlier", False)][["customer_id", "total_revenue"]].to_dict(
                orient="records"
            )
            if "is_outlier" in df
            else []
        ),
        "timestamp": datetime.now().isoformat(),
    }

    os.makedirs("output", exist_ok=True)

    with open("output/quality_report.json", "w") as f:
        json.dump(report, f, indent=4)


def load(df, engine, config):
    df.to_sql(config["output"]["table"], engine, if_exists="replace", index=False)

    os.makedirs("output", exist_ok=True)
    df.to_csv(config["output"]["csv"], index=False)

    logging.info(f"Loaded {len(df)} rows")


def main():

    config = load_config("config.json")  # or config_product.json

    engine = create_engine(
        os.getenv(
            "DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/amman_market"
        )
    )

    start_time = datetime.now()

    logging.info("Extracting...")
    last_run = get_last_run(engine)
    data = extract(engine, last_run, config)

    logging.info(f"Extracted {sum(len(v) for v in data.values())} total rows")

    logging.info("Transforming...")
    summary = transform(data, config)

    logging.info(f"Transformed to {len(summary)} rows")

    rows_processed = len(summary)

    logging.info("Validating...")
    checks = validate(summary, config)

    generate_quality_report(summary, checks)

    if len(summary) > 0:
        logging.info("Loading...")
        load(summary, engine, config)
    else:
        logging.info("No new data to load — skipping load step")

    end_time = datetime.now()
    execution_time = (end_time - start_time).total_seconds()

    logging.info(f"Execution time: {execution_time:.2f} seconds")

    log_run(engine, start_time, end_time, rows_processed, "success")

    logging.info("ETL complete.")


if __name__ == "__main__":
    main()
