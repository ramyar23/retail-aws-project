from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("Retail Glue Job") \
    .getOrCreate()

# -------------------------
# Read Raw CSV from S3
# -------------------------
df = spark.read.option("header", True) \
    .option("inferSchema", True) \
    .csv("s3://your-retail-bucket/raw/superstore.csv")

# -------------------------
# Clean Data
# -------------------------
clean = (
    df.dropna()
      .dropDuplicates()
      .withColumnRenamed("Order ID", "order_id")
      .withColumnRenamed("Order Date", "order_date")
      .withColumnRenamed("Ship Date", "ship_date")
      .withColumnRenamed("Customer Name", "customer_name")
      .withColumnRenamed("Product Name", "product_name")
      .withColumnRenamed("Sub-Category", "sub_category")
)

# -------------------------
# Convert Date
# -------------------------
clean = clean.withColumn(
    "order_date",
    to_date(col("order_date"), "M/d/yyyy")
)

# -------------------------
# Add Partition Columns
# -------------------------
clean = clean.withColumn("year", year("order_date")) \
             .withColumn("month", month("order_date"))

# -------------------------
# SILVER Layer
# -------------------------
clean.write.mode("overwrite") \
    .partitionBy("year","month") \
    .parquet("s3://your-retail-bucket/silver/")

# -------------------------
# GOLD 1 Region KPI
# -------------------------
region_kpi = clean.groupBy("Region").agg(
    round(sum("Sales"),2).alias("sales"),
    round(sum("Profit"),2).alias("profit"),
    count("order_id").alias("orders")
)

region_kpi.write.mode("overwrite") \
    .parquet("s3://your-retail-bucket/gold/region_kpi/")

# -------------------------
# GOLD 2 Category KPI
# -------------------------
category_kpi = clean.groupBy("Category").agg(
    round(sum("Sales"),2).alias("sales"),
    round(sum("Profit"),2).alias("profit")
)

category_kpi.write.mode("overwrite") \
    .parquet("s3://your-retail-bucket/gold/category_kpi/")

# -------------------------
# GOLD 3 Top Customers
# -------------------------
top_customers = clean.groupBy("customer_name").agg(
    round(sum("Sales"),2).alias("spend")
).orderBy(col("spend").desc())

top_customers.limit(20).write.mode("overwrite") \
    .parquet("s3://your-retail-bucket/gold/top_customers/")

prigit nt("Glue Job Completed")