# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

# COMMAND ----------

# MAGIC %md
# MAGIC **Data Reading**

# COMMAND ----------

# # Azure Databricks environment
# df =  spark.read.format("parquet")\
#         .load("abfss://bronze@databricksete.dfs.core.windows.net/customers")

# COMMAND ----------

df = spark.table("projects.bronze.customers")

# COMMAND ----------

# Drop column
df = df.drop("_rescued_data")

# COMMAND ----------

# split the domain
df = df.withColumn("domains", split(col("email"), '@')[1])

# COMMAND ----------

# count the number of domains
df.groupBy("domains").agg(count("customer_id").alias("total_customer")).sort("total_customer", ascending=False).display()

# COMMAND ----------

df_gmail = df.filter(col('domains') == "gmail.com")
time.sleep(5)

df_yahoo = df.filter(col('domains') == "yahoo.com")
time.sleep(5)

df_hotmail = df.filter(col('domains') == "hotmail.com")


# COMMAND ----------

df = df.withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name")))
df = df.drop('first_name', 'last_name')

# COMMAND ----------

# MAGIC %md
# MAGIC **Wrtie Data**

# COMMAND ----------

# # Azure Databricks environment
# df.write.mode("append").format("delta").save("dbfss://silver@databricksete.dfs.core.windows.net/customers")

# COMMAND ----------

df.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable("projects.silver.customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC --select * from projects.silver.customers;

# COMMAND ----------

