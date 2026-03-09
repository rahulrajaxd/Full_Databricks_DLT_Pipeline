import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_dim_stations",
    table_properties={"quality": "gold"}
)
def gold_dim_stations():

    df = dlt.read("silver_stations")

    return (
        df
        .withColumn("StationKey", monotonically_increasing_id())
        .select(
            "StationKey",
            "StationID",
            "StationHub",
            "City",
            "State",
            "CreatedDate"
        )
    )