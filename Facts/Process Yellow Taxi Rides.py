# Databricks notebook source
# DBTITLE 1,Without Unity Catalog - Authenticate to Data Lake using Access Key
# Run only if not using Unity Catalog

# Replace the values: *** Data Lake Name ***, *** Data Lake Access Key ***

# storage_account_name = "*** Data Lake Name ***"
# storage_account_access_key = "*** Data Lake Access Key ***"

# spark.conf.set(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net", storage_account_access_key)

# COMMAND ----------

dbutils.widgets.text("ProcessMonth", "202501", "Month (YYYYMM)")

# COMMAND ----------

processMonth = dbutils.widgets.get("ProcessMonth")

print(processMonth)

# COMMAND ----------

# MAGIC %md ### A. Define File Path

# COMMAND ----------

# DBTITLE 1,Define file path as variable
# Replace the values: *** Data Lake Name ***, *** Data Lake Access Key ***

yellowTaxisFilePath = f"/Volumes/main/test_alm/delta_lake_raw_data/YellowTaxis_{processMonth}.csv"

print (yellowTaxisFilePath)

# COMMAND ----------

# MAGIC %md ### B. Read File by Applying Schema

# COMMAND ----------

# DBTITLE 1,Define schema
from pyspark.sql.types import *
from pyspark.sql.functions import *

# Create schema for Yellow Taxi Data

yellowTaxiSchema = (
                        StructType
                        ([ 
                            StructField("VendorId"               , IntegerType()   , True),
                            StructField("lpep_pickup_datetime"   , TimestampType() , True),
                            StructField("lpep_dropoff_datetime"  , TimestampType() , True),
                            StructField("passenger_count"        , DoubleType()    , True),
                            StructField("trip_distance"          , DoubleType()    , True),
                            StructField("RatecodeID"             , DoubleType()    , True),
                            StructField("store_and_fwd_flag"     , StringType()    , True),
                            StructField("PULocationID"           , IntegerType()   , True),
                            StructField("DOLocationID"           , IntegerType()   , True),
                            StructField("payment_type"           , IntegerType()   , True),
                            StructField("fare_amount"            , DoubleType()    , True),
                            StructField("extra"                  , DoubleType()    , True),
                            StructField("mta_tax"                , DoubleType()    , True),
                            StructField("tip_amount"             , DoubleType()    , True),
                            StructField("tolls_amount"           , DoubleType()    , True),
                            StructField("improvement_surcharge"  , DoubleType()    , True),
                            StructField("total_amount"           , DoubleType()    , True),
                            StructField("congestion_surcharge"   , DoubleType()    , True),
                            StructField("airport_fee"            , DoubleType()    , True)
                        ])
                   )

# COMMAND ----------

# DBTITLE 1,Read data by passing schema
# Create DataFrame by applying the schema

yellowTaxiDF = (
                    spark
                        .read
                        .option("header", "true")

                        .schema(yellowTaxiSchema)

                        .csv(yellowTaxisFilePath)
                )

# Print schema
yellowTaxiDF.printSchema()

# COMMAND ----------

# MAGIC %md ### C. Clean Data

# COMMAND ----------

# MAGIC %md #### C.1. Accuracy Check: Filter inaccurate data

# COMMAND ----------

# DBTITLE 1,Use where/filter
yellowTaxiDF = (
                  yellowTaxiDF
    
                      .where("passenger_count > 0")

                      .filter(col("trip_distance") > 0.0)
               )

# COMMAND ----------

# MAGIC %md #### C.2. (a) Completeness Check: Drop rows with nulls

# COMMAND ----------

# DBTITLE 1,Use na.drop
yellowTaxiDF = (
                   yellowTaxiDF    
                          .na.drop('all')
               )

# COMMAND ----------

# MAGIC %md #### C.2. (b) Completeness Check: Replace nulls with default values

# COMMAND ----------

# DBTITLE 1,Use na.fill
defaultValueMap = {'payment_type': 5, 'RateCodeID': 1}


yellowTaxiDF = (
                   yellowTaxiDF    
                      .na.fill(defaultValueMap)
               )

# COMMAND ----------

# MAGIC %md #### C.3. Uniqueness Check: Drop duplicate rows

# COMMAND ----------

# DBTITLE 1,Use dropDuplicates
yellowTaxiDF = (
                   yellowTaxiDF
                          .dropDuplicates()
               )

# COMMAND ----------

# MAGIC %md #### C.4. Timeliness Check: Remove records outside the bound

# COMMAND ----------

# DBTITLE 1,Use where/filter
yellowTaxiDF = (
    
                    yellowTaxiDF
                        .where("lpep_pickup_datetime >= '2025-01-01' AND lpep_dropoff_datetime < '2025-02-01'")
               )

# COMMAND ----------

# MAGIC %md ### D. Transform Data

# COMMAND ----------

# MAGIC %md #### D.1. Select Limited Columns

# COMMAND ----------

# DBTITLE 1,Use select
yellowTaxiDF = (
                   yellowTaxiDF

                        # Select only limited columns
                        .select(
                                  "VendorId",
                             
                                  col("passenger_count").cast(IntegerType()),
                            
                                  column("trip_distance").alias("TripDistance"),
                            
                                  yellowTaxiDF.lpep_pickup_datetime,
                            
                                  "lpep_dropoff_datetime",
                                  "PULocationID",
                                  "DOLocationID",
                                  "RatecodeID",
                                  "total_amount",
                                  "payment_type"
                               )
               )

# COMMAND ----------

# MAGIC %md #### D.2. Rename Columns

# COMMAND ----------

# DBTITLE 1,Use withColumnRenamed
yellowTaxiDF = (
                   yellowTaxiDF                        
                        
                        .withColumnRenamed("passenger_count", "PassengerCount")
    
                        .withColumnRenamed("lpep_pickup_datetime", "PickupTime")
                        .withColumnRenamed("lpep_dropoff_datetime", "DropTime")
                        .withColumnRenamed("PUlocationID", "PickupLocationId")
                        .withColumnRenamed("DOlocationID", "DropLocationId")
                        .withColumnRenamed("total_amount", "TotalAmount")
                        .withColumnRenamed("payment_type", "PaymentType")    
               )

# COMMAND ----------

# MAGIC %md #### D.3. (a) Create Derived Columns - TripYear, TripMonth, TripDay

# COMMAND ----------

# DBTITLE 1,Use withColumn and select
# Create derived columns for year, month and day
yellowTaxiDF = (
                  yellowTaxiDF
    
                        .withColumn("TripYear", year(col("PickupTime")))
    
                        .select(
                                    "*",
                            
                                    expr("month(PickupTime) AS TripMonth"),
                            
                                    dayofmonth(col("PickupTime")).alias("TripDay")
                               )
               )

# COMMAND ----------

# MAGIC %md #### D.3. (b) Create Derived Column - TripTimeInMinutes

# COMMAND ----------

# DBTITLE 1,Use dynamic expression
tripTimeInSecondsExpr = unix_timestamp(col("DropTime")) - unix_timestamp(col("PickupTime"))


tripTimeInMinutesExpr = round(tripTimeInSecondsExpr / 60)


yellowTaxiDF = (
                  yellowTaxiDF
                        .withColumn("TripTimeInMinutes", tripTimeInMinutesExpr)
               )

# COMMAND ----------

# MAGIC %md #### D.3. (c) Create Derived Column - TripType

# COMMAND ----------

# DBTITLE 1,Use when-otherwise
tripTypeColumn = (
                    when(
                            col("RatecodeID") == 6,
                              "SharedTrip"
                         )
                    .otherwise("SoloTrip")
                 )    


yellowTaxiDF = (
                  yellowTaxiDF
    
                        .withColumn("TripType", tripTypeColumn)
               )

# COMMAND ----------

# MAGIC %md ### E. Save Data to Data Lake as Spark (Delta) Table

# COMMAND ----------

# MAGIC %md #### E.1. Create Catalog and Schema in Unity Catalog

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

# MAGIC %md #### E.2. Save DataFrame as Delta Table

# COMMAND ----------

# DBTITLE 1,Store data in delta format
(
    yellowTaxiDF
        .write

        .mode("overwrite")

        .partitionBy("VendorId")

        .format("delta")
        
        .saveAsTable("taxicatalog.rides.yellowtaxis")
)

# COMMAND ----------

# DBTITLE 1,Setup return value
dbutils.notebook.exit("success")
