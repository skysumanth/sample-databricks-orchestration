# Databricks notebook source
# DBTITLE 1,i should need to write this for every notebook
spark.sql("USE CATALOG underwriting_catalog")
spark.sql("USE SCHEMA loan_schema")

# COMMAND ----------

# DBTITLE 1,simply pastin gthis from chatgpt :)
audit = spark.sql("""

SELECT
current_timestamp() run_time,
count(*) total_records
FROM xml_bronze

""")

audit.write \
.format("delta") \
.mode("append") \
.saveAsTable("etl_audit_log")

# COMMAND ----------

