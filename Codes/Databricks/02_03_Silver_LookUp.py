# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Notebook Lookup Titles

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameter

# COMMAND ----------

dbutils.widgets.text("weekday","7")

# COMMAND ----------

var = int(dbutils.widgets.get("weekday"))

# COMMAND ----------

dbutils.jobs.taskValues.set(key="weekoutput",value=var)
