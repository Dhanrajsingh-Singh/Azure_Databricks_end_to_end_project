# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df = spark.table("projects.bronze.regions")

# COMMAND ----------

df= df.drop("_rescued_data")

# COMMAND ----------

# MAGIC %md
# MAGIC **Write**

# COMMAND ----------

df.write.format("delta")\
        .mode("overwrite")\
        .saveAsTable("projects.silver.regions")

# COMMAND ----------

