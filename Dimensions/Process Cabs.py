# Databricks notebook source
# DBTITLE 1,Without Unity Catalog - Authenticate to Data Lake using Access Key
# Run only if not using Unity Catalog

# Replace the values: *** Data Lake Name ***, *** Data Lake Access Key ***

# storage_account_name = "*** Data Lake Name ***"
# storage_account_access_key = "*** Data Lake Access Key ***"

# spark.conf.set(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net", storage_account_access_key)

# COMMAND ----------

# MAGIC %md ### A. Define File Path

# COMMAND ----------

# DBTITLE 1,Define file path as variable
# Replace the values: ***ContainerName***, ***DataLakeName*** and file path (if required)

cabsFilePath = "/Volumes/main/test_alm/delta_lake_raw_data/Cabs.csv"

print (cabsFilePath)

# COMMAND ----------

# MAGIC %md ### B. Read File by Inferring Schema

# COMMAND ----------

# DBTITLE 1,Read data by inferring schema
# Create DataFrame by applying the schema

cabsDF = (
            spark
                .read
                .option("header", "true")

                .option("inferSchema", "true")

                .csv(cabsFilePath)
         )

# Print schema
cabsDF.printSchema()

# COMMAND ----------

# MAGIC %md ### C. Save Data to Data Lake as Spark (Delta) Table

# COMMAND ----------

# MAGIC %md #### C.1. Create Catalog and Schema in Unity Catalog

# COMMAND ----------

# DBTITLE 1,Using SQL
# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS taxicatalog;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS taxicatalog.rides;
# MAGIC
# MAGIC -- For Hive Metastore
# MAGIC -- CREATE SCHEMA IF NOT EXISTS hive_metastore.rides;

# COMMAND ----------

# MAGIC %md #### C.2. Save DataFrame as Delta Table

# COMMAND ----------

# DBTITLE 1,Store data in delta format
(
    cabsDF
        .write

        .mode("overwrite")

        .format("delta")
        
        .saveAsTable("taxicatalog.rides.cabs")
)
