import dlt
from pyspark.sql.functions import *

@dlt.table(name="silver_transactions")
@dlt.expect_or_drop("valid_amount", "TotalAmount > 0")
def silver_transactions():

    return (
        dlt.read_stream("bronze_transactions")
        .drop("_rescued_data")
        .withColumnRenamed("QuantityLiters", "Quantity")
    )