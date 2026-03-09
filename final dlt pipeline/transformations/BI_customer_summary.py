import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_customer_summary",
    table_properties={"quality": "gold"}
)
def gold_customer_summary():

    fact = dlt.read("gold_fact_transactions")
    customer = dlt.read("gold_dim_customers")
    date = dlt.read("gold_dim_date")

    df = (
        fact
        .join(customer, "CustomerKey")
        .join(date, "DateKey")
    )

    return (
        df.groupBy(
            "CustomerID",
            "MembershipType",
            "City",
            "Year"
        )
        .agg(
            sum("TotalAmount").alias("TotalSpend"),
            sum("Quantity").alias("TotalFuelPurchased"),
            countDistinct("TransactionID").alias("TotalTransactions"),
            avg("TotalAmount").alias("AvgSpendPerTransaction")
        )
    )