import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_product_summary",
    table_properties={"quality": "gold"}
)
def gold_product_summary():

    fact = dlt.read("gold_fact_transactions")
    product = dlt.read("gold_dim_products")
    customer = dlt.read("gold_dim_customers")
    date = dlt.read("gold_dim_date")
    station = dlt.read("gold_dim_stations")

    df = (
        fact
        .join(product, "ProductKey")
        .join(customer, "CustomerKey")
        .join(date, "DateKey")
        .join(station, "StationKey")
    )

    return (
        df.groupBy(
            "FuelType",
            "ProductID",
            "Year",
            "Month",
            "StationHub"
        )
        .agg(
            sum("TotalAmount").alias("TotalRevenue"),
            sum("Quantity").alias("TotalQuantity"),
            countDistinct("TransactionID").alias("TotalTransactions"),
            avg("Price").alias("AvgPrice")
        )
    )