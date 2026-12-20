# Databricks notebook source
var = dbutils.jobs.taskValues.get(taskKey="Weekday_LookUp",key="weekoutput")

# COMMAND ----------

print(var)
