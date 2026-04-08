# Databricks notebook source
dbutils.widgets.text("env","dev")
dbutils.widgets.text("source_system","xml_api")

env = dbutils.widgets.get("env")
source = dbutils.widgets.get("source_system")

print(env, source)