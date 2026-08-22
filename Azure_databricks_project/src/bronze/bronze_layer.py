# Databricks notebook source
# MAGIC %md
# MAGIC **Dynamic Capabilities**

# COMMAND ----------

# MAGIC %md
# MAGIC we have multiple source folders like- custmer, orders, products, and region etc, so we need to read all the folders dynamically.
# MAGIC
# MAGIC - prameteries the nootebook
# MAGIC - using foreach loop
# MAGIC - using workflows

# COMMAND ----------

dbutils.widgets.text("file_name", "")

# COMMAND ----------

p_file_name = dbutils.widgets.get("file_name")

# COMMAND ----------

p_file_name

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading

# COMMAND ----------

checkpoint_path = f"/Volumes/projects/default/streaming_metadata/checkpoints/{p_file_name}_injection"
schema_path = f"/Volumes/projects/default/streaming_metadata/schemas/{p_file_name}_injection"
source_path = f"/Volumes/projects/default/sources/{p_file_name}"

df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("cloudFiles.schemaLocation", schema_path)\
        .load(source_path)

df = (df.writeStream\
        .option("checkpointLocation", checkpoint_path)\
        .trigger(once=True)\
        .toTable(f"projects.bronze.{p_file_name}"))



# COMMAND ----------

# #Azure Databricks environment code
# df = spark.read.format("cloudFiles")\
#         .option("cloudFiles.format", "parquet")\
#         .option("cloudFiles.schemaLocation", f"abfss://bronze@databricksete.dfs.core.windows.net/checkpoint_{p_file_name}")\
#         .load(f"abfss://source@databricksete.dfs.core.windows.net/{p_file_name}")

# df.writeStream.format("parquet")\
#         .outputMode("append")\
#         .option("checkpointLocation", f"adfss://bronze@databricksete.dfs.core.windows.net/checkpoint_{p_file_name}")\
#         .option("path", f"abfss://bronze@databricksete.dfs.core.windows.net/{p_file_name}")\
#         .trigger(once=True)\
#         .start()

# COMMAND ----------

# MAGIC %sql
# MAGIC --drop table projects.default.orders_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from projects.default.customers_bronze; --1,990 
# MAGIC
# MAGIC -- select * from projects.default.products_bronze limit 5; -- 490 

# COMMAND ----------

