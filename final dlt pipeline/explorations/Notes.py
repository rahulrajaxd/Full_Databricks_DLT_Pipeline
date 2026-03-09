# Databricks notebook source
# MAGIC %sql
# MAGIC select * from fuel_business_catalog.dltschema.silver_inventory

# COMMAND ----------

# MAGIC %sql
# MAGIC select x.ProductKey,x.ProductID,x.FuelType,x.Price,y.ProductKey from fuel_business_catalog.dltschema.gold_dim_products x join fuel_business_catalog.dltschema.silver_transactions y on x.ProductKey=y.ProductKey

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fuel_business_catalog.dltschema.gold_fact_transactions

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists fuel_business_catalog.dltschema.bronze_customers;
# MAGIC drop table if exists fuel_business_catalog.dltschema.silver_customers;
# MAGIC drop table if exists fuel_business_catalog.dltschema.bronze_stations;
# MAGIC drop table if exists fuel_business_catalog.dltschema.silver_stations;
# MAGIC drop table if exists fuel_business_catalog.dltschema.bronze_products;
# MAGIC drop table if exists fuel_business_catalog.dltschema.silver_products;
# MAGIC drop table if exists fuel_business_catalog.dltschema.bronze_transactions;
# MAGIC drop table if exists fuel_business_catalog.dltschema.silver_transactions;
# MAGIC drop table if exists fuel_business_catalog.dltschema.gold_fact_transactions;
# MAGIC drop table if exists fuel_business_catalog.dltschema.gold_dim_customers;
# MAGIC drop table if exists fuel_business_catalog.dltschema.gold_dim_products;
# MAGIC drop table if exists fuel_business_catalog.dltschema.gold_dim_stations 
# MAGIC
