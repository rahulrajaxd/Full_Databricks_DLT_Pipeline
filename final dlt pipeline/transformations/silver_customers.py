import dlt
from pyspark.sql.functions import *

# 1️⃣ Streaming view
@dlt.view(name="customers_cleaned")
@dlt.expect_or_drop("valid_age", "Age > 18")
def customers_cleaned():
    return (
        dlt.read_stream("bronze_customers")
            .drop("_rescued_data")
            .filter(col("CustomerID").isNotNull())
            .withColumnRenamed("Email", "Email_ID")
           # .withColumn("RegistrationDate", to_timestamp(col("RegistrationDate")))
            .withColumn("LastName", initcap(col("LastName")))
            .withColumn("FirstName", initcap(col("FirstName")))
            .withColumn("Gender", upper(col("Gender")))
            .withColumn(
                "AgeCategory",
                when(col("Age") < 25, "Young")
                .when(col("Age") < 60, "Adult")
                .otherwise("Senior")
            )
    )

# 2️⃣ Create streaming target
dlt.create_streaming_table("silver_customers")

# 3️⃣ Apply SCD Type 2
dlt.apply_changes(
    target="silver_customers",
    source="customers_cleaned",
    keys=["CustomerID"],
    sequence_by=col("RegistrationDate"),
    stored_as_scd_type="2"
)