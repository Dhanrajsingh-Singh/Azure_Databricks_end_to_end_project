# Databricks notebook source
# MAGIC %md
# MAGIC ### **DLT Pipeline**

# COMMAND ----------

# MAGIC %md
# MAGIC **Streaming Table**

# COMMAND ----------

# Expectations



# COMMAND ----------

# # Azure Environment
# import dlt
# from pyspark.sql.functions import *

# @dlt.table()

# def DimProducts_stage():
#     df = spark.readStream.table("projects.silver.products")
#     return df

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS projects.gold.checkpoints;

# COMMAND ----------

# MAGIC %md
# MAGIC **Enable CDF:**

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE projects.silver.products
# MAGIC SET TBLPROPERTIES (
# MAGIC     delta.enableChangeDataFeed = true
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC **Then read changes**

# COMMAND ----------

# Create streaming table (DLT equivalent)
from pyspark.sql.functions import *

df = (spark.readStream
      .option("readChangeFeed", "true")
      .option("startingVersion", 3)
      .table("projects.silver.products")
      .drop(
          "_change_type",
          "_commit_version",
          "_commit_timestamp"
      )
    )

df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/Volumes/projects/gold/checkpoints/DimProducts_CDF_v3") \
    .trigger(availableNow=True) \
    .toTable("projects.gold.DimProducts_steg")

# COMMAND ----------

# MAGIC %md
# MAGIC Here, I used Change Data Feed (CDF) to process only incremental changes from the source table. The steps followed are:
# MAGIC
# MAGIC - Enable CDF on the source Delta table.
# MAGIC - Identify the version from which CDF is enabled.
# MAGIC - Read change data using CDF starting from the required version.
# MAGIC - Drop the CDF metadata columns (_change_type, _commit_version, _commit_timestamp) before loading the data into the target table.

# COMMAND ----------

# %sql
# SELECT max(version)
# FROM (DESCRIBE HISTORY projects.silver.products)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DESCRIBE HISTORY projects.silver.products;

# COMMAND ----------

# MAGIC %md
# MAGIC Sol 1: Ignore changes
# MAGIC     -   if you only care about new inserts and don't care about updates/deletes
# MAGIC     
# MAGIC     spark.readStream \
# MAGIC         .option("skipChangeCommits", "true")\
# MAGIC         .table("source_table")
# MAGIC
# MAGIC Sol 2: Fresh Checkpoint
# MAGIC     -  if you want to updated data reflected:
# MAGIC         -  stop the stream
# MAGIC         -  delete checkpoint folder
# MAGIC         -  Restart stream.
# MAGIC     
# MAGIC Sol 3: Full Refresh (DLT)
# MAGIC     - for delta live table: Full Refresh
# MAGIC
# MAGIC Sol 4: Materialized Views (Recommended)
# MAGIC     - If you need to handle these changes, please switch to MV.
# MAGIC     - B/c MV can properly handle: UPDATE, DELETE, MERGE, REPLACE TABLE.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from projects.gold.dimproducts_steg limit(5);

# COMMAND ----------

# MAGIC %md
# MAGIC **Streaming View**

# COMMAND ----------

# #Azure Databricks Environment
# @dlt.view

# def DimProducts():
#     df = spark.readStream.table("projects.gold.DimProducts_steg")
#     return df

# COMMAND ----------

df = spark.table("projects.gold.dimproducts_steg")
df.createOrReplaceTempView("Live_DimProducts_steg")

# COMMAND ----------

# MAGIC %md
# MAGIC **Dimproducts**

# COMMAND ----------

# #Azure databricks environment (for DLT) SCD-2

# dlt.create_streaming_table("DimProducts")

# dlt.apply_changes(
#     target = "DimProducts",
#     source = "Live_DimProducts_steg",
#     keys = ["product_id"],
#     sequence_by = col("updated_timestamp"),
#     stored_as_scd_type = 2
# )

# COMMAND ----------

# MAGIC %md
# MAGIC **Without DLT can be implemented using Structured Streaming + Delta MERGE.
# MAGIC **

# COMMAND ----------

# from delta.tables import DeltaTable
# from pyspark.sql.functions import current_timestamp, lit


# def scd2_merge(batch_df, batch_id):

#     target_table = "projects.gold.DimProducts"

#     # ==================================================
#     # STEP 1 : First Load
#     # ==================================================
#     if not spark.catalog.tableExists(target_table):

#         (
#             batch_df
#             .withColumn("start_date", current_timestamp())
#             .withColumn("end_date", lit(None).cast("timestamp"))
#             .withColumn("is_current", lit(True))
#             .write
#             .format("delta")
#             .mode("overwrite")
#             .saveAsTable(target_table)
#         )
#         return

#     # ==================================================
#     # STEP 2 : Read Target Table
#     # ==================================================
#     target_delta = DeltaTable.forName(spark, target_table)

#     current_target_df = (
#         spark.table(target_table)
#         .filter("is_current = true")
#     )

#     # ==================================================
#     # STEP 3 : Identify New or Changed Records
#     # ==================================================
#     changed_df = (
#         batch_df.alias("s")
#         .join(
#             current_target_df.alias("t"),
#             on="product_id",
#             how="left"
#         )
#         .filter(
#             """
#             t.product_id IS NULL
#             OR t.product_name <> s.product_name
#             OR t.price <> s.price
#             """
#         )
#         .select("s.*")
#     )

#     # Optional Optimization
#     if changed_df.limit(1).count() == 0:
#         print("No changes found")
#         return

#     # ==================================================
#     # STEP 4 : Expire Existing Current Records
#     # ==================================================
#     target_delta.alias("t") \
#         .merge(
#             changed_df.alias("s"),
#             """
#             t.product_id = s.product_id
#             AND t.is_current = true
#             """
#         ) \
#         .whenMatchedUpdate(
#             set={
#                 "is_current": "false",
#                 "end_date": "current_timestamp()"
#             }
#         ) \
#         .execute()

#     # ==================================================
#     # STEP 5 : Insert New Version Records
#     # ==================================================
#     (
#         changed_df
#         .withColumn("start_date", current_timestamp())
#         .withColumn("end_date", lit(None).cast("timestamp"))
#         .withColumn("is_current", lit(True))
#         .write
#         .format("delta")
#         .mode("append")
#         .saveAsTable(target_table)
#     )

#     print("SCD Type 2 merge completed")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 1 — Define the target table**

# COMMAND ----------

target_table = "projects.gold.DimProducts"

print("Target table:", target_table)

print("Table exists:",
      spark.catalog.tableExists(target_table))

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 2 — Check your source batch_df**
# MAGIC - Before creating the target, we need to make sure batch_df actually contains data.

# COMMAND ----------

batch_df = spark.table("live_dimproducts_steg")

print("Number of records:", batch_df.count())

print("Source schema:")
batch_df.printSchema()

print("Source data:")
batch_df.show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 3 — Prepare the first-load DataFrame**

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

first_load_df = (
    batch_df
    .withColumn("start_date", current_timestamp())
    .withColumn("end_date", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(True))
)

first_load_df.printSchema()

first_load_df.show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 4 — Create the target table**

# COMMAND ----------

(
    first_load_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print("Target table created.")

# COMMAND ----------

# Verify the table
print(
    "Table exists:",
    spark.catalog.tableExists(target_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 6 — Find the physical Delta location**

# COMMAND ----------

spark.sql(f"""
DESCRIBE DETAIL {target_table}
""").select(
    "name",
    "format",
    "location"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 7 — Verify SCD-2 columns**

# COMMAND ----------

spark.sql(f"""
DESCRIBE {target_table}
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 8 — Read only current records**

# COMMAND ----------

current_target_df = (
    spark.table(target_table)
    .filter("is_current = true")
)

current_target_df.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 9 — Create DeltaTable object**

# COMMAND ----------

from delta.tables import DeltaTable

target_delta = DeltaTable.forName(
    spark,
    target_table
)

print("DeltaTable object created successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 10 — Test the change detection logic**

# COMMAND ----------

changed_df = (
    batch_df.alias("s")
    .join(
        current_target_df.alias("t"),
        on="product_id",
        how="left"
    )
    .filter(
        """
        t.product_id IS NULL
        OR t.product_name <> s.product_name
        OR t.price <> s.price
        """
    )
    .select("s.*")
)

# COMMAND ----------

changed_df.show(truncate=False)

# COMMAND ----------

changed_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 11 — Expire the old record**

# COMMAND ----------

target_delta.alias("t") \
    .merge(
        changed_df.alias("s"),
        """
        t.product_id = s.product_id
        AND t.is_current = true
        """
    ) \
    .whenMatchedUpdate(
        set={
            "is_current": "false",
            "end_date": "current_timestamp()"
        }
    ) \
    .execute()

# COMMAND ----------

spark.table(target_table).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 12 — Insert the new version**

# COMMAND ----------

new_version_df = (
    changed_df
    .withColumn("start_date", current_timestamp())
    .withColumn("end_date", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(True))
)

# COMMAND ----------

new_version_df.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Then append:

# COMMAND ----------

(
    new_version_df
    .write
    .format("delta")
    .mode("append")
    .saveAsTable(target_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 13 — Final SCD-2 verification**

# COMMAND ----------

spark.table(target_table) \
    .orderBy("product_id", "start_date") \
    .show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Step 0 → Verify catalog/schema
# MAGIC        ↓
# MAGIC Step 1 → Define target
# MAGIC        ↓
# MAGIC Step 2 → Check batch_df
# MAGIC        ↓
# MAGIC Step 3 → Prepare first_load_df
# MAGIC        ↓
# MAGIC Step 4 → Create table
# MAGIC        ↓
# MAGIC Step 5 → Verify table
# MAGIC        ↓
# MAGIC Step 6 → Check physical location
# MAGIC        ↓
# MAGIC Step 7 → Verify columns
# MAGIC        ↓
# MAGIC Step 8 → Read current records
# MAGIC        ↓
# MAGIC Step 9 → Create DeltaTable
# MAGIC        ↓
# MAGIC Step 10 → Detect changes
# MAGIC        ↓
# MAGIC Step 11 → Expire old version
# MAGIC        ↓
# MAGIC Step 12 → Insert new version
# MAGIC        ↓
# MAGIC Step 13 → Verify SCD-2

# COMMAND ----------

