# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG underwriting_catalog;
# MAGIC USE SCHEMA loan_schema;
# MAGIC SHOW VOLUMES IN underwriting_catalog.loan_schema;

# COMMAND ----------

import xml.etree.ElementTree as ET

# landing_path = "/Volumes/underwriting_catalog/loan_schema/landing/"

# COMMAND ----------

# DBTITLE 1,incremental load
landing_path = "/Volumes/underwriting_catalog/loan_schema/loan_volume/"
files = dbutils.fs.ls(landing_path)

# COMMAND ----------

# DBTITLE 1,XML parsing
records = []

for file in files:

    xml_content = dbutils.fs.head(file.path)

    root = ET.fromstring(xml_content)

    for food in root.findall("food"):

        name = food.find("name").text
        price = food.find("price").text
        calories = food.find("calories").text

        records.append((name, price, calories))

# COMMAND ----------

# DBTITLE 1,data farame (bronze)
columns = [
"item_name",
"price",
"calories"
]

bronze_df = spark.createDataFrame(records,columns)

# COMMAND ----------

bronze_df.show()

# COMMAND ----------

# DBTITLE 1,Adding meta data columns
from pyspark.sql.functions import *

bronze_df = bronze_df \
.withColumn("ingestion_time",current_timestamp()) \
.withColumn("source_system",lit("xml_api"))

# COMMAND ----------

# DBTITLE 1,save here, lets get back when erro comes in 'landin'
from pyspark.sql.functions import *

bronze_df = bronze_df \
.withColumn("ingestion_time",current_timestamp()) \
.withColumn("source_system",lit("xml_api"))

# COMMAND ----------

# DBTITLE 1,saving it as a table
bronze_df.write \
.format("delta") \
.mode("append") \
.saveAsTable("xml_bronze")

# COMMAND ----------

