# Databricks notebook source
# MAGIC %md
# MAGIC - UPSERT = UPDATE + INSERT
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

init_load_flag = int(dbutils.widgets.get("init_load_flag"))

# COMMAND ----------

df = spark.sql("select * from projects.silver.customers");

# COMMAND ----------

# Removing dupplicates

df = df.dropDuplicates(subset = ['customer_id'])

# COMMAND ----------

# MAGIC %md
# MAGIC **Before creating surrogate** key we need to identify **new and old records** b/c we don't want to generate a new surrogate key for a customer that already exists in the dimension table.
# MAGIC
# MAGIC Now **Q.** Earlier we already drop duplicates then how duplicates will come ➔ dropDuplicates() only removes duplicates within the incoming dataset, but it does not tell you whether a record already exists in the target dimension table.
# MAGIC -   this will support both SCD type-1 or type-2.

# COMMAND ----------

if init_load_flag == 0:
    df_old = spark.sql('''select DimCustomerKey, customer_id, create_date, update_date from projects.gold.DimCustomers''')

else:
    df_old = spark.sql('''select 0 DimCustomerKey, 0 customer_id, 0 create_date, 0 update_date from projects.silver.customers where 1==0 ''')

# COMMAND ----------

# Renaming columns of old_df

df_old = df_old.withColumnRenamed("DimCustomerKey", "old_DimCustomerKey")\
               .withColumnRenamed("customer_id", "old_customer_id")\
               .withColumnRenamed("create_date", "old_create_date")\
               .withColumnRenamed("update_date", "old_update_date")

# COMMAND ----------

df_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Surrogate Key - All the vaues**

# COMMAND ----------

df = df.withColumn("DimCustomerKey", monotonically_increasing_id()+lit(1))

# COMMAND ----------

# MAGIC %md
# MAGIC **Applying the join with**

# COMMAND ----------

df_join = df.join(df_old, "customer_id" == df_old.old_customer_id, "left")

# COMMAND ----------

# MAGIC %md
# MAGIC - After df_join.display() in DimCustomerKey(), customer_id, create_date, and update_date all -- if this column are showing 'null' values then this records are new.

# COMMAND ----------

# MAGIC %md
# MAGIC **Seperating New vs Old records**

# COMMAND ----------

df_new = df_join.filter(df_join['old_DimCustomerKey'].isNull())

# COMMAND ----------

df_old = df_join.filter(df_join['old_DimCustomerKey'].isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC **Preparing df_old**

# COMMAND ----------

# Droping all the columns which are not required in the old dataframe
df_old = df_old.drop('old_DimCustomerKey', 'old_customer_id', 'old_update_date')

# Renaming "old_DimCustomerKey" column to "DimCustomerKey"
df_old = df_old.withColumnRenamed("old_DimCustomerKey", "DimCustomerKey")

# Renaming "old_create_date" column to "create_date"
df_old = df_old.withColumnRenamed("old_create_date", "create_date")
df_old = df_old.withColumn("create_date", to_timestamp(col("create_date")))

# Recreating "update_date" column with current timestamp
df_old = df_old.withColumn("update_date", current_timestamp())



# COMMAND ----------

# MAGIC %md
# MAGIC **Preapring df_new**

# COMMAND ----------

# Dropping all columns which are not required
df_new = df_new.drop("old_DimCustomerKey", "old_customer_id", "old_create_date", "old_update_date")

# Recreating "create_date", "update_date" column with current timestamp
ct = current_timestamp()
df_new = df_new.withColumn("create_date", ct)\
                .withColumn("update_date", ct)

# COMMAND ----------

# MAGIC %md
# MAGIC **Surrogate Key - From 1**

# COMMAND ----------

df_new = df_new.withColumn("DimCustomerKey", monotonically_increasing_id()+lit(1))

# COMMAND ----------

df_new.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Adding Max Surrogate key**

# COMMAND ----------

if init_load_flag == 1:
    max_surrogate_key = 0
else:
    df_maxsur = spark.sql("select max(DimCustomerKey) as max_surrogate_key from projects.gold.DimCustomers")

    #Converting df_maxsur to max_surrogate_key variable
    max_surrogate_key = df_maxsur.collect()[0]['max_surrogate_key']


# COMMAND ----------

# MAGIC %md
# MAGIC -   In above cell 1st time running get error that dimcustomer not found, but why it go in else conntion - problem is while initializing init_load_flag not convert in integer because widget always returns string.

# COMMAND ----------

df_new = df_new.withColumn("DimCustomerKey", lit(max_surrogate_key) + col("DimCustomerKey"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Union of df_old & df_new**

# COMMAND ----------

df_final = df_new.unionByName(df_old)

# COMMAND ----------

df_final.limit(5).display()

# COMMAND ----------

# MAGIC %md
# MAGIC **SCD Type - 1** : upsert logic will apply here
# MAGIC

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

# #Azure Databricks environment

# if (spark.catalog.tableExists("databricks_cata.gold.DimCustomers")):

#     dlt_obj = DeltaTable.forPath(spark, "abfss://gold@databricksete.dfs.core.windows.net/DimCustomers")

#     dlt_obj.alias("trg").merge(df_final.alias("src"), "trg.DimCustomerKey = src.DimCustomerKey")\
#         .whenMatchedUpdateAll()\
#         .whenNotMatchedInsertAll()\
#         .execute()
# else:
#     df_final.write.mode("overwrite")\
#     .format("delta")\
#     .option("path", "abfss://gold@databricksete.dfs.core.windows.net/DimCustomers")\
#     .saveAsTable("databricks_cata.gold.DimCustomers")   

# COMMAND ----------

if (spark.catalog.tableExists("projects.gold.DimCustomers")):

    dlt_obj = DeltaTable.forName(spark, "projects.gold.DimCustomers")

    dlt_obj.alias("trg").merge(df_final.alias("src"), "trg.DimCustomerKey = src.DimCustomerKey")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
else:
    df_final.write.mode("overwrite")\
    .format("delta")\
    .saveAsTable("projects.gold.DimCustomers")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from projects.gold.dimcustomers limit(5);

# COMMAND ----------

