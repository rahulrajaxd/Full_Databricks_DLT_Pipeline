import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_station_summary",
    table_properties={"quality": "gold"}
)
def gold_station_summary():

    fact = dlt.read("gold_fact_transactions")
    date = dlt.read("gold_dim_date")
    station = dlt.read("gold_dim_stations")

    df = (
        fact
        .join(date, "DateKey")
        .join(station, "StationKey")
    )

    return (
        df.groupBy(
            "Year",
            "Quarter",
            "Month",
            "Day",
            "TransactionDate",
            "City",
            "State",
            "StationHub",
            "StationID"
        )
        .agg(
            sum("TotalAmount").alias("TotalRevenue"),
            sum("Quantity").alias("TotalQuantity"),
            countDistinct("TransactionID").alias("TotalTransactions"),
            avg("TotalAmount").alias("AvgTransactionValue"),
            (sum("TotalAmount") / sum("Quantity")).alias("AvgPricePerLiter")
        )
    )