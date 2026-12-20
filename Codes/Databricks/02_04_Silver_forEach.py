# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Data Transformation (Title files)

# COMMAND ----------

df = spark.read.format("delta")\
        .option("header",True)\
        .option("inferSchema",True)\
        .load("abfss://01-bronze@project03storage.dfs.core.windows.net/netflix_titles")

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

df = df.fillna({"duration_minutes" : 0, "duration_seasons":0})

# COMMAND ----------

df = df.withColumn("duration_minutes",col('duration_minutes').cast(IntegerType()))\
        .withColumn("duration_seasons",col('duration_seasons').cast(IntegerType()))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df_vis = df.groupBy("type").agg(count("*").alias("total_count"))
display(df_vis)

# COMMAND ----------

df_type_errors = df.filter(~df.type.isin('Movie', 'TV Show'))
df_type_errors.display()

# COMMAND ----------

df = df.where(df.type.isin('Movie', 'TV Show'))
df_vis = df.groupBy("type").agg(count("*").alias("total_count"))
display(df_vis)

# COMMAND ----------

df = df.withColumn("short_title",split(col('title'),':')[0])
df.limit(10).display()

# COMMAND ----------

df = df.withColumn("rating",split(col('rating'),'-')[1])\
        .fillna({'rating': 'R'})
df.limit(10).display()

# COMMAND ----------

df = df.withColumn("type_flag",when(col('type')=='Movie',1)\
                            .when(col('type')=='TV Show',2)\
                            .otherwise(0))
df.limit(10).display()

# COMMAND ----------

df = df.withColumn("duration_ranking",dense_rank().over(Window.orderBy(col('duration_minutes').desc())))

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

df.createOrReplaceTempView("temp_view") #If we want to create views

# COMMAND ----------

df.createOrReplaceGlobalTempView("global_view") #If we want to create a view for all notebooks

# COMMAND ----------

df = spark.sql("""
                select * 
                from global_temp.global_view
               """)

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

df.write.format("delta")\
        .mode("overwrite")\
        .option("path","abfss://02-silver@project03storage.dfs.core.windows.net/netflix_titles")\
        .save()
