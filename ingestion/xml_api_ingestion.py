# Databricks notebook source
# DBTITLE 1,.checking wether the spark is included or not.
from pyspark.sql import SparkSession

spark.sql("SELECT 1")

# COMMAND ----------

# DBTITLE 1,creating & checking wether the catalogs/volumes exist or not
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS underwriting_catalog;
# MAGIC
# MAGIC USE CATALOG underwriting_catalog;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS loan_schema;
# MAGIC
# MAGIC USE loan_schema;
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS loan_volume;
# MAGIC SHOW VOLUMES IN underwriting_catalog.loan_schema;

# COMMAND ----------

# DBTITLE 1,importing functions
import requests
import numpy as np
import pandas as pd
from datetime import datetime
import uuid

# COMMAND ----------

# DBTITLE 1,API params
dbutils.widgets.text("api_url","https://www.w3schools.com/xml/simple.xml")
api_url = dbutils.widgets.get("api_url")

# COMMAND ----------

# DBTITLE 1,generating batch id usinng UUID(uniqueidentifier)
batchid = str(uuid.uuid4())

# COMMAND ----------

# DBTITLE 1,API csll
response = requests.get(api_url)
xml_data = response.text
print("API retrieved ..")

# COMMAND ----------

# DBTITLE 1,Landing
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
# print(timestamp)
path =  f"/Volumes/underwriting_catalog/loan_schema/loan_volume/xml_{timestamp}.xml"
dbutils.fs.put(path, xml_data, True)
print("saved to landing")

# COMMAND ----------

import uuid

batch_id = str(uuid.uuid4())

print("Batch ID:", batch_id)

# COMMAND ----------

# DBTITLE 1,Meta data
metadata = [(batch_id, api_url, timestamp)]

meta_df = spark.createDataFrame(
metadata,
["batch_id","source","ingestion_time"]
)

meta_df.write \
.format("delta") \
.mode("append") \
.saveAsTable("etl_batch_log")

# COMMAND ----------

