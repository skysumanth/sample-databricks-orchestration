# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG underwriting_catalog;
# MAGIC USE SCHEMA loan_schema;
# MAGIC SHOW VOLUMES IN underwriting_catalog.loan_schema;

# COMMAND ----------

# DBTITLE 1,importing requireds.....practicing the second line ...
from pyspark.sql.functions import *
from pyspark.sql.functions import col, regexp_replace, when, lit, current_timestamp

# COMMAND ----------

bronze = spark.table("xml_bronze")

# COMMAND ----------

# DBTITLE 1,standardize
silver = bronze \
.withColumn(
"price",
regexp_replace("price","\\$","").cast("double")
) \
.withColumn(
"calories",
col("calories").cast("int")
)

# COMMAND ----------

silver = silver.filter(col("price") > 0)

silver = silver.dropDuplicates(["item_name"])

# COMMAND ----------

# DBTITLE 1,adding business columns
silver = silver \
.withColumn("price_category",
when(col("price") > 7,"HIGH")
.when(col("price") > 5,"MEDIUM")
.otherwise("LOW")
)

# COMMAND ----------

# DBTITLE 1,saving silver here
silver.write \
.format("delta") \
.mode("append") \
.saveAsTable("xml_silver")

# COMMAND ----------

