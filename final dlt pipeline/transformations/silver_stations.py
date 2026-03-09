import dlt
from pyspark.sql.functions import *

# 1️⃣ Cleaned streaming view
@dlt.view(name="stations_cleaned")
@dlt.expect_or_drop("valid_ID", "StationID is NOT NULL")
def stations_cleaned():

    return (
        dlt.read_stream("bronze_stations")
        .drop("_rescued_data")
        .withColumnRenamed("StationName", "StationHub")
        .withColumn("City", lower(col("City")))
        .withColumn("State", upper(col("State")))
        #.withColumn("Country", lit("INDIA"))

         # CreatedDate for SCD sequencing
        .withColumn("CreatedDate", current_timestamp())
    )


# 2️⃣ Create streaming target table
dlt.create_streaming_table("silver_stations")


# 3️⃣ Apply SCD Type 1
dlt.apply_changes(
    target="silver_stations",
    source="stations_cleaned",
    keys=["StationID"],
    sequence_by=col("CreatedDate"),
    stored_as_scd_type="1"
)