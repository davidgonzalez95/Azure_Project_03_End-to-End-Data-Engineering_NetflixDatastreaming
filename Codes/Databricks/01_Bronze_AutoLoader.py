# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental Data Loading using AutoLoader

# COMMAND ----------

checkpoint_location = "abfss://checkpoint-state@project03storage.dfs.core.windows.net/checkpoint"

# COMMAND ----------

df = spark.readStream\
  .format("cloudFiles")\
  .option("cloudFiles.format", "csv")\
  .option("cloudFiles.schemaLocation", checkpoint_location)\
  .load("abfss://00-raw@project03storage.dfs.core.windows.net/")

# COMMAND ----------

query = df.writeStream\
  .option("checkpointLocation", checkpoint_location)\
  .trigger(processingTime='10 seconds')\
  .start("abfss://01-bronze@project03storage.dfs.core.windows.net/netflix_titles")

# COMMAND ----------

# Run the stream for X seconds (In this case, it is stopped when running 120 seconds)
query.awaitTermination(120)  # Stops the stream after 120 seconds (2 minutes)

# Stop the stream manually (optional, in case it keeps running for some reason)
query.stop()
