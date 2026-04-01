"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""

from sqlalchemy import create_engine
import pandas as pd
import os


def extract(engine):
    """Extract all source tables from PostgreSQL into DataFrames.

    Args:
        engine: SQLAlchemy engine connected to the amman_market database

    Returns:
        dict: {"customers": df, "products": df, "orders": df, "order_items": df}
    """
    # TODO: Implement extraction
    customers = pd.read_sql("SELECT * FROM customers", engine)
    products = pd.read_sql("SELECT * FROM products", engine)
    orders = pd.read_sql("SELECT * FROM orders", engine)
    order_items = pd.read_sql("SELECT * FROM order_items", engine)
    return {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
    }


def transform(data_dict):
    """Transform raw data into customer-level analytics summary.

    Steps:
    1. Join orders with order_items and products
    2. Compute line_total (quantity * unit_price)
    3. Filter out cancelled orders (status = 'cancelled')
    4. Filter out suspicious quantities (quantity > 100)
    5. Aggregate to customer level: total_orders, total_revenue,
       avg_order_value, top_category

    Args:
        data_dict: dict of DataFrames from extract()

    Returns:
        DataFrame: customer-level summary with columns:
            customer_id, customer_name, city, total_orders,
            total_revenue, avg_order_value, top_category
    """
    # TODO: Implement transformation

    customers = data_dict["customers"]
    products = data_dict["products"]
    orders = data_dict["orders"]
    order_items = data_dict["order_items"]
    ##JOINING
    df = orders.merge(order_items, on="order_id")
    df = df.merge(products, on="product_id")
    df = df.merge(customers, on="customer_id")

    ##LINE TOTAL CALC.
    df["line_total"] = df["quantity"] * df["unit_price"]

    ##FILTER CANCELLED
    df = df[df["status"] != "cancelled"]

    ##FILTER SUSPICIOUS
    df = df[df["quantity"] <= 100]

    ##AGGREGATION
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

    ##SUMMARY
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
    summary.rename(columns={"name": "customer_name"}, inplace=True)

    return summary


def validate(df):
    """Run data quality checks on the transformed DataFrame.

    Checks:
    - No nulls in customer_id or customer_name
    - total_revenue > 0 for all customers
    - No duplicate customer_ids
    - total_orders > 0 for all customers

    Args:
        df: transformed customer summary DataFrame

    Returns:
        dict: {check_name: bool} for each check

    Raises:
        ValueError: if any critical check fails
    """
    # TODO: Implement validation
    checks = {}

    checks["no_null_ids_names"] = (
        df["customer_id"].isna().sum() == 0 and df["customer_name"].isna().sum() == 0
    )

    checks["positive_revenue"] = (df["total_revenue"] > 0).all()
    checks["no_duplicates"] = df["customer_id"].is_unique
    checks["positive_orders"] = (df["total_orders"] > 0).all()

    for check, passed in checks.items():
        status = "PASS" if passed else "FAIL"
        print(f"  [{status}] {check}")

    if not all(checks.values()):
        raise ValueError("Data quality checks failed")

    return checks


def load(df, engine, csv_path):
    """Load customer summary to PostgreSQL table and CSV file.

    Args:
        df: validated customer summary DataFrame
        engine: SQLAlchemy engine
        csv_path: path for CSV output
    """
    # TODO: Implement loading

    df.to_sql("customer_analytics", engine, if_exists="replace", index=False)

    os.makedirs(os.path.dirname(csv_path), exist_ok=True)

    df.to_csv(csv_path, index=False)

    print(f"Loaded {len(df)} rows to customer_analytics table and {csv_path}")


def main():
    """Orchestrate the ETL pipeline: extract -> transform -> validate -> load."""
    # TODO: Implement main orchestration

    engine = create_engine(
        os.getenv(
            "DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/amman_market"
        )
    )

    print("Extracting...")
    data = extract(engine)
    print(f"  Extracted {sum(len(v) for v in data.values())} total rows")

    print("Transforming...")
    summary = transform(data)
    print(f"  Transformed to {len(summary)} customer summaries")

    print("Validating...")
    validate(summary)

    print("Loading...")
    load(summary, engine, "output/customer_analytics.csv")

    print("ETL complete.")


if __name__ == "__main__":
    main()
