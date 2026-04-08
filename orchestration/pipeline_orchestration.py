# Databricks notebook source
spark.sql("USE CATALOG underwriting_catalog")
spark.sql("USE SCHEMA loan_schema")

# COMMAND ----------

# dbutils.notebook.run("/Workspace/dev/config/pipeline_config",600)

# COMMAND ----------

# dbutils.notebook.run("/Workspace/dev/config/pipeline_config",600)

# dbutils.notebook.run("/Workspace/dev/ingestion/xml_api_ingestion",600)

# dbutils.notebook.run("/Workspace/dev/bronze/bronze_load",600)

# dbutils.notebook.run("/Workspace/dev/silver/silver_transformation",600)

# dbutils.notebook.run("/Workspace/dev/gold/gold_aggregation",600)

# dbutils.notebook.run("/Workspace/dev/audit/audit_logging",600)

# COMMAND ----------

