import dlt
from pyspark.sql.functions import *

@dlt.table(name="silver_invoice")
def silver_invoice():

    return (
        dlt.read_stream("bronze_invoice")   # use stream if bronze is streaming
        .drop("_rescued_data")
        .withColumnRenamed("InvoiceAmount", "Amount")
        .withColumnRenamed("PaymentStatus", "Status")
        .withColumn(
            "Status",
            when(col("Status") == "Cancelled", "Failed")
            .when(col("Status") == "Paid", "Success")
            .otherwise("Pending")
        )
    )