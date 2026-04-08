# Databricks notebook source
spark.sql("USE CATALOG underwriting_catalog")
spark.sql("USE SCHEMA loan_schema")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG underwriting_catalog;
# MAGIC USE SCHEMA loan_schema;
# MAGIC SHOW VOLUMES IN underwriting_catalog.loan_schema;

# COMMAND ----------

# DBTITLE 1,aggregation
gold = spark.sql("""

SELECT 
price_category,
count(*) total_items,
avg(price) avg_price,
max(calories) max_calories
FROM xml_silver
GROUP BY price_category

""")

# COMMAND ----------

gold.write \
.format("delta") \
.mode("overwrite") \
.saveAsTable("xml_gold")

# COMMAND ----------

