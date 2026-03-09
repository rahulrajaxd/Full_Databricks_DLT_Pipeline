import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_dim_customers",
    table_properties={"quality": "gold"}
)
def gold_dim_customers():

    df = dlt.read("silver_customers")

    return (
        df
        .withColumn("CustomerKey", monotonically_increasing_id())
        .withColumn(
        "IsCurrent",
        when(col("__END_AT").isNull(), True).otherwise(False))
        
        .select(
            "CustomerKey",
            "CustomerID",
            "FirstName",
            "LastName",
            "Gender",
            "Age",
            "AgeCategory",
            "City",
            "MembershipType",
            "RegistrationDate",
            "__START_AT",
            "__END_AT",
            "IsCurrent"
        )
    )