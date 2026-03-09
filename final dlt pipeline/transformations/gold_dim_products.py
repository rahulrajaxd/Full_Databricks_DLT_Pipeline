import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_dim_products",
    table_properties={"quality": "gold"}
)
def gold_dim_products():

    df = dlt.read("silver_products")

    return (
        df
        .withColumn("ProductKey", monotonically_increasing_id())
        .select(
            "ProductKey",
            "ProductID",
            "FuelType",
            "Price",
            "PriceCategory",
            "CreatedDate"
        )
    )