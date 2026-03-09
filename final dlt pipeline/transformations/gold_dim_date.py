import dlt
from pyspark.sql.functions import *

@dlt.table(
    name="gold_dim_date",
    table_properties={"quality": "gold"}
)
def gold_dim_date():

    start_date = "2023-01-01"
    end_date   = "2026-12-31"

    df = (
        spark.sql(f"""
            SELECT explode(sequence(
                to_date('{start_date}'),
                to_date('{end_date}'),
                interval 1 day
            )) as TransactionDate
        """)
    )

    return (
        df
        .withColumn("DateKey", date_format("TransactionDate", "yyyyMMdd").cast("int"))
        .withColumn("Year", year("TransactionDate"))
        .withColumn("Month", month("TransactionDate"))
        .withColumn("MonthName", date_format("TransactionDate", "MMMM"))
        .withColumn("Quarter", quarter("TransactionDate"))
        .withColumn("WeekOfYear", weekofyear("TransactionDate"))
        .withColumn("Day", dayofmonth("TransactionDate"))
        .withColumn("DayName", date_format("TransactionDate", "EEEE"))
    )