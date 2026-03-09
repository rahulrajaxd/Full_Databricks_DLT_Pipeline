import dlt
from pyspark.sql.functions import *

# 1️⃣ Streaming cleaned view
@dlt.view(name="inventory_cleaned")
def inventory_cleaned():

    return (
        dlt.read_stream("bronze_inventory")
        .drop("_rescued_data")

        # Rename column
        .withColumnRenamed("CurrentStockLiters", "Stock")

        # Convert DATE → TIMESTAMP for sequencing
        .withColumn("LastRefillDate", col("LastRefillDate").cast("timestamp"))

        # Optional derived columns
        #.withColumn("LastUpdatedDate", col("LastRefillDate"))
        .withColumn("Year", year("LastRefillDate"))
        #.withColumn("Month", month("LastRefillDate"))
        #.withColumn("Day", dayofmonth("LastRefillDate"))
    )


# 2️⃣ Create streaming target table
dlt.create_streaming_table("silver_inventory")


# 3️⃣ Apply SCD Type 1 (overwrite latest stock)
dlt.apply_changes(
    target="silver_inventory",
    source="inventory_cleaned",
    keys=["StationID", "ProductID"],
    sequence_by=col("LastRefillDate"),
    stored_as_scd_type="1"
)