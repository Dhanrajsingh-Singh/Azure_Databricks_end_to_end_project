# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC **Data Reading**

# COMMAND ----------

df = spark.table("projects.bronze.products")

# COMMAND ----------

# # Azure databricks environment

# df = spark.read.format("parquet")\
#         .load("abfss://bronze@databricksete.dfs.core.windows.net/products")

# COMMAND ----------

df = df.drop("_rescued_data")

# COMMAND ----------

df.createOrReplaceTempView("products")

# COMMAND ----------

# MAGIC %md
# MAGIC **Functions**

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace function projects.bronze.discount_func(p_price double)
# MAGIC returns double
# MAGIC language sql
# MAGIC return p_price * 0.90

# COMMAND ----------

# MAGIC %sql
# MAGIC select product_id, price, projects.bronze.discount_func(price) as discounted_price
# MAGIC from products
# MAGIC limit 10

# COMMAND ----------

# MAGIC %md
# MAGIC **expr()** is used when you want to write a transformation using Spark SQL syntax inside DataFrame code.

# COMMAND ----------

df = df.withColumn("discounted_price", expr("projects.bronze.discount_func(price)"))


# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace function projects.bronze.upper_func(p_brand string)
# MAGIC returns string
# MAGIC language python
# MAGIC as
# MAGIC $$
# MAGIC     return p_brand.upper()
# MAGIC $$
# MAGIC     

# COMMAND ----------

# MAGIC %sql
# MAGIC select product_id, brand, projects.bronze.upper_func(brand) as brand_upper
# MAGIC from products;

# COMMAND ----------

# MAGIC %md
# MAGIC **Write**

# COMMAND ----------

df.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable("projects.silver.products")

# COMMAND ----------

# # Azuredatabricks environment
# df.write.format("delta")\
#     .mode("overwrite")\
#     .option("path", "abfss://silver@databricksete.dfs.core.windows.net/products")\
#     .save()

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from projects.silver.products limit(5);

# COMMAND ----------

