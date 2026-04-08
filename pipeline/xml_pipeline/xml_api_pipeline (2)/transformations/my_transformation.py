import dlt
import requests
import xml.etree.ElementTree as ET

from pyspark.sql.functions import *
from pyspark.sql.types import *

# -------------------------
# RAW XML INGESTION
# -------------------------

@dlt.table(
    name="xml_raw_dlt",
    comment="Raw XML API Data"
)
def xml_raw():

    url = "https://www.w3schools.com/xml/simple.xml"

    response = requests.get(url)

    xml_data = response.text

    return spark.createDataFrame([(xml_data,)], ["xml_data"])


# -------------------------
# BRONZE LAYER
# -------------------------

@dlt.table(
    name="xml_bronze_dlt",
    comment="Bronze Layer"
)
def xml_bronze():

    df = dlt.read("xml_raw_dlt")

    return df.withColumn(
        "ingestion_time",
        current_timestamp()
    )


# -------------------------
# SILVER LAYER
# -------------------------

@dlt.table(
    name="xml_silver_dlt",
    comment="Silver Clean Data"
)
def xml_silver():

    df = dlt.read("xml_bronze_dlt")

    return df.withColumn(
        "processed_time",
        current_timestamp()
    )


# -------------------------
# GOLD LAYER
# -------------------------

@dlt.table(
    name="xml_gold_dlt",
    comment="Gold Aggregation"
)
def xml_gold():

    df = dlt.read("xml_silver")

    return df.groupBy().agg(
        count("*").alias("total_records")
    )