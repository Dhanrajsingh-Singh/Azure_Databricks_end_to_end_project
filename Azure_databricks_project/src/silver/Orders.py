# Databricks notebook source
# MAGIC %md
# MAGIC **Data Reading**

# COMMAND ----------

df = spark.table("projects.bronze.orders")

# COMMAND ----------

#display(df.limit(5))

# COMMAND ----------

## Azure Databricks Environment
# df = spark.read.format("parquet")\
#         .load("dbfs://bronze@databricksete.dfs.core.windows.net/orders")

# display(df)

# COMMAND ----------

# # To see the schema
# df.printSchema()

# COMMAND ----------

# Column Rename
df = df.withColumnRenamed("_rescued_data", "rescued_data")

# COMMAND ----------

# Drop the Column
df = df.drop("rescued_data")

# COMMAND ----------

# Date transformation
from pyspark.sql.functions import to_timestamp, col

df = df.withColumn("order_date", to_timestamp(col("order_date")))
#display(df)

# COMMAND ----------

# Add new column 'year'
from pyspark.sql.functions import year

df = df.withColumn("year", year(col("order_date")))
#display(df)

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

df1 = df.withColumn("flag", dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

# COMMAND ----------

df1 = df1.withColumn("rank_flag", rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

# COMMAND ----------

df1 = df1.withColumn("row_flag", row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

# COMMAND ----------

# MAGIC %md
# MAGIC **Class - OPP**
# MAGIC
# MAGIC Previously, we applied window functions by hardcoding each operation one by one. Now, we will create a generic function that can be used dynamically for different window function requirements.

# COMMAND ----------

class windows:
    def dense_rank(self, df):
        df_dense_rank = df.withColumn("flag", dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

        return df_dense_rank

    def rank(self, df):
        df_rank = df.withColumn("rank_flag", rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

        return df_rank

    def row_number(self, df):
        df_row_number = df.withColumn("row_flag", row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))

        return df_row_number


# COMMAND ----------

df_new = df

# COMMAND ----------

obj = windows()

# COMMAND ----------

df_results = obj.dense_rank(df_new)
#df_results.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Data Writing**
# MAGIC
# MAGIC - This time we should save data in delta format

# COMMAND ----------

df.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable("projects.silver.orders")

# COMMAND ----------

# # Azure databricks environment
# df.write.format("delta").mode("overwrite").save("abfss://silver@databricksete.dfs.core.windows.net/orders")

# COMMAND ----------

