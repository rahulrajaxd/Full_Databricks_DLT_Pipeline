import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_fact_fuel_inventory",
    table_properties={"quality": "gold"}
)
def gold_fact_fuel_inventory():

    inv = dlt.read("silver_inventory")
    prod = dlt.read("gold_dim_products")
    st   = dlt.read("gold_dim_stations")

    fact = (
        inv
        .join(prod, "ProductID", "left")
        .join(st, "StationID", "left")
    )

    return (
        fact.select(


            col("InventoryID"),
            col("StationID"),
            col("ProductID"),
            

            # Measures
            col("Stock"),
            col("ReorderLevel"),

            # Analytics flags
            when(col("Stock") <= col("ReorderLevel"), "Low Stock")
                .otherwise("Sufficient")
                .alias("StockStatus"),

            col("FuelType"),
            col("StationHub")
        )
    )
