import dlt
from pyspark.sql.functions import *
import xml.etree.ElementTree as ET
import requests

@dlt.table(
name="xml_raw",
comment="Raw XML Data"
)
def xml_raw():

    url = "https://www.w3schools.com/xml/simple.xml"

    response = requests.get(url)

    xml_data = response.text

    return spark.createDataFrame([(xml_data,)], ["xml_data"])

@dlt.table(
name="xml_raw",
comment="Raw XML Data"
)
def xml_raw():

    url = "https://www.w3schools.com/xml/simple.xml"

    response = requests.get(url)

    xml_data = response.text

    return spark.createDataFrame([(xml_data,)], ["xml_data"])

@dlt.table(
name="xml_silver"
)
def xml_silver():

    df = dlt.read("xml_bronze")

    return df.withColumn(
        "processed_time",
        current_timestamp()
    )

@dlt.table(
name="xml_gold"
)
def xml_gold():

    df = dlt.read("xml_silver")

    return df.groupBy().agg(
        count("*").alias("total_records")
    )

