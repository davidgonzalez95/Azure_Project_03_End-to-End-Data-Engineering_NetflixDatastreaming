# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Notebook forEach

# COMMAND ----------

# MAGIC %md
# MAGIC ### Variables

# COMMAND ----------

var_src_folder = dbutils.widgets.get("sourcefolder")
var_trg_folder = dbutils.widgets.get("targetfolder")

# COMMAND ----------

df = spark.read.format("csv")\
        .option("header",True)\
        .option("inferSchema",True)\
        .load(f"abfss://01-bronze@project03storage.dfs.core.windows.net/{var_src_folder}")

# COMMAND ----------

df.write.format("delta")\
        .mode("append")\
        .option("path",f"abfss://02-silver@project03storage.dfs.core.windows.net/{var_trg_folder}")\
        .save()
