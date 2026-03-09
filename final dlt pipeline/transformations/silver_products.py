import dlt
from pyspark.sql.functions import *

# 1️⃣ Cleaned streaming view
@dlt.view(name="products_cleaned")
@dlt.expect_or_drop("valid_price", "Price > 0")
def products_cleaned():

    return (
        dlt.read_stream("bronze_products")
        .drop("_rescued_data")
        

        # Rename once
        .withColumnRenamed("PricePerUnit", "Price")

        .withColumn("FuelType", initcap(col("FuelType")))

        # Use renamed column
        .withColumn("PriceCategory",
                    when(col("Price") < 100, "Low")
                    .when(col("Price") < 300, "Medium")
                    .otherwise("High")
        )

        # CreatedDate for SCD sequencing
        .withColumn("CreatedDate", current_timestamp())
    )


# 2️⃣ Create streaming target table
dlt.create_streaming_table("silver_products")


# 3️⃣ Apply SCD Type 1
dlt.apply_changes(
    target="silver_products",
    source="products_cleaned",
    keys=["ProductID"],
    sequence_by=col("CreatedDate"),
    stored_as_scd_type="1"
)