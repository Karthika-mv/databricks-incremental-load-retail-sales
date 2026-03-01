# Databricks notebook source
# Load initial CSV
bronze_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("/Volumes/workspace/demo/raw-data/orders_jan.csv")

# Show sample
bronze_df.show()

# Save to Delta Bronze table
bronze_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.demo.load_bronze")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.demo.load_bronze

# COMMAND ----------

from pyspark.sql.functions import year, month, weekofyear

# Load Bronze Table
bronze_df = spark.table("workspace.demo.load_bronze")

# Clean & remove duplicates
silver_df = bronze_df.dropna().dropDuplicates()

# Add derived columns
silver_df = silver_df.withColumns({
    "year": year("Date"),
    "month": month("Date"),
    "weekofyear": weekofyear("Date")
})

# Save Silver Table
silver_df.write.format("delta").mode("overwrite").saveAsTable("workspace.demo.load_silver")
silver_df.display()

# COMMAND ----------

# New data file → orders_feb.csv
# Read new data into a DataFrame

incremental_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("/Volumes/workspace/demo/raw-data/orders_feb.csv")

# Apply same transformations as Silver

incremental_df = incremental_df.dropna().dropDuplicates()
incremental_df = incremental_df.withColumns({
    "year": year("Date"),
    "month": month("Date"),
    "weekofyear": weekofyear("Date")
})

# COMMAND ----------

# Merge Incremental Data into Silver Table
from delta.tables import DeltaTable

# Load Silver Delta Table
silver_table = DeltaTable.forName(spark, "workspace.demo.load_silver")

# Merge incremental data
silver_table.alias("silver").merge(
    incremental_df.alias("inc"),
    "silver.Store = inc.Store AND silver.Date = inc.Date"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.demo.load_silver ORDER BY Date

# COMMAND ----------

# Gold Layer (Aggregated Analytics)

from pyspark.sql.functions import sum, avg, round

# Store Performance
gold_store = silver_table.toDF().groupBy("Store").agg(
    sum("Weekly_Sales").alias("Total_Sales"),
    round(avg("Weekly_Sales"),2).alias("Avg_Sales")
)

gold_store.write.format("delta").mode("overwrite").saveAsTable("workspace.demo.gold_load_store_sales")

# Monthly Sales Trend
gold_month = silver_table.toDF().groupBy("year","month").agg(
    round(sum("Weekly_Sales"),2).alias("Monthly_Sales")
)
gold_month.write.format("delta").mode("overwrite").saveAsTable("workspace.demo.gold_load_monthly_sales")

# COMMAND ----------

# Versioning & Audit
# Load previous version of Silver table
silver_prev = spark.read.format("delta") \
    .option("versionAsOf", 1) \
    .table("workspace.demo.load_silver")

silver_prev.display()