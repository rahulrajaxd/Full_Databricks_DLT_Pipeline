import dlt
from pyspark.sql.functions import *

storage_account = "safuelpoc"
base_path = f"abfss://raw1@{storage_account}.dfs.core.windows.net/source"

def bronze_reader(entity):
    return (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"abfss://raw1@{storage_account}.dfs.core.windows.net/schema/{entity}")
        .load(f"{base_path}/{entity}/"))
    
@dlt.table(name="bronze_customers")
def bronze_customers():
    return bronze_reader("customers")

@dlt.table(name="bronze_products")
def bronze_products():
    return bronze_reader("products")

@dlt.table(name="bronze_stations")
def bronze_stations():
    return bronze_reader("stations")

@dlt.table(name="bronze_transactions")
def bronze_transactions():
    return bronze_reader("transactions")

@dlt.table(name="bronze_invoice")
def bronze_invoice():
    return bronze_reader("invoice")

@dlt.table(name="bronze_inventory")
def bronze_inventory():
    return bronze_reader("inventory")