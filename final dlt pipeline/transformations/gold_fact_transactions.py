import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_fact_transactions",
    comment="Gold Fact Table - Fuel Transactions for BI"
)
def gold_fact_transactions():

    tx = dlt.read("silver_transactions")
    cust = dlt.read("gold_dim_customers")
    prod = dlt.read("gold_dim_products")
    st = dlt.read("gold_dim_stations")
    dim_date = dlt.read("gold_dim_date")

    # Create DateKey in fact
    tx = tx.withColumn(
        "DateKey",
        date_format(col("TransactionDate"), "yyyyMMdd").cast("int")
    )

    fact = (
        tx
        .join(
            cust.filter(col("IsCurrent") == True),
            tx.CustomerID == cust.CustomerKey,
            "left"
        )
        .join(
            prod,
            tx.ProductID == prod.ProductKey,
            "left"
        )
        .join(
            st,
            tx.StationID == st.StationKey,
            "left"
        )
        .join(
            dim_date,
            tx.DateKey == dim_date.DateKey,
            "left"
        )
    )

    return fact.select(
        tx.TransactionID,
        tx.DateKey,
        cust.CustomerKey,
        prod.ProductKey,
        st.StationKey,
        tx.Quantity,
        tx.TotalAmount,
        prod.FuelType,
        st.StationHub,
        tx.TransactionDate
    )