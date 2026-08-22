# Databricks notebook source
# MAGIC %md
# MAGIC **Fact Orders**

# COMMAND ----------

# Data Reading

df = spark.sql("select * from projects.silver.orders")
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC A fact table primarily contains dimension keys and numeric measures, but may also contain degenerate dimension attributes such as Transaction_ID, Order_ID, or Claim_Number.

# COMMAND ----------

df_dimcus = spark.sql("select DimCustomerKey, customer_id as dim_customer_id from projects.gold.dimcustomers ")

df_dimpro = spark.sql("select product_id as DimProductKey, product_id as dim_product_id from projects.gold.dimproducts")

# COMMAND ----------

# MAGIC %md
# MAGIC **Fact DataFrame**

# COMMAND ----------

df_fact = df.join(df_dimcus, df.customer_id == df_dimcus.dim_customer_id, how='left').join(df_dimpro, df.product_id == df_dimpro.dim_product_id, how='left')

df_fact_new = df_fact.drop('dim_customer_id', 'dim_product_id', 'customer_id', 'product_id')

# COMMAND ----------

# MAGIC %md
# MAGIC **Upsert on Fact Table**

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

if spark.catalog.tableExists("projects.gold.Factorders"):
    dlt_obj = DeltaTable.forName(spark, "projects.gold.Factorders")

    # Deduplicate df_fact_new by the merge key columns
    df_fact_new_dedup = df_fact_new.dropDuplicates(["order_id", "DimCustomerKey", "DimProductKey"])

    dlt_obj.alias("trg").merge(df_fact_new_dedup.alias("src"), "trg.order_id = src.order_id AND trg.DimCustomerKey = src.DimCustomerKey AND trg.DimproductKey = src.Dimproductkey")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()

else:
    df_fact_new.write.format("delta").mode("overwrite").saveAsTable("projects.gold.Factorders")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from projects.gold.factorders limit(5);