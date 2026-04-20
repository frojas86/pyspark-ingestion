# PySpark Concepts and Learning Guide

This document explains fundamental PySpark concepts in an easy-to-understand way.

## Table of Contents
1. [What is Spark?](#what-is-spark)
2. [DataFrame Basics](#dataframe-basics)
3. [Reading Data](#reading-data)
4. [Transformations](#transformations)
5. [Actions](#actions)
6. [Common Operations](#common-operations)
7. [Performance Tips](#performance-tips)

---

## What is Spark?

### Traditional Python vs Spark

**Traditional Python (Pandas)**:
```
Your Computer RAM
├── Load entire file into memory
├── Process data on single core
└── Limited to data that fits in RAM
```

**Apache Spark**:
```
Cluster (multiple computers)
├── Distributed data across many machines
├── Process in parallel across cores
└── Can handle data much larger than any single machine's RAM
```

### Key Advantages of Spark
1. **Speed**: Parallel processing makes it 10-100x faster than single-core processing
2. **Scalability**: Handles massive datasets that don't fit in RAM
3. **Ease of use**: PySpark makes it accessible to Python developers
4. **Multiple languages**: Works with Python, Scala, Java, R, SQL

---

## DataFrame Basics

### What is a DataFrame?

A DataFrame is like a spreadsheet or SQL table, but distributed across a cluster:

```
Traditional Spreadsheet         Spark DataFrame
┌─────────────────────────┐    Partition 1  Partition 2  Partition 3
│ ID | Name | Age | City  │    ┌────────┐   ┌────────┐   ┌────────┐
├─────────────────────────┤    │ ID|Name│   │ ID|Name│   │ ID|Name│
│ 1  | Alice| 28 | NYC   │    │ 1 |A   │   │ 3 |C   │   │ 5 |E   │
│ 2  | Bob  | 35 | LA    │    │ 2 |B   │   │ 4 |D   │   │ 6 |F   │
│ 3  | Charlie| 32 | NYC   │    └────────┘   └────────┘   └────────┘
│ 4  | Diana| 29 | SF    │
│ 5  | Eve  | 40 | NYC   │
└─────────────────────────┘
```

### Creating DataFrames

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()

# Method 1: From a list of data
data = [
    ("Alice", 28),
    ("Bob", 35),
    ("Charlie", 32)
]
df = spark.createDataFrame(data, ["name", "age"])

# Method 2: From a Pandas DataFrame
import pandas as pd
pandas_df = pd.DataFrame({"name": ["Alice", "Bob"], "age": [28, 35]})
df = spark.createDataFrame(pandas_df)

# Method 3: From a file (CSV, JSON, Parquet, etc.)
df = spark.read.csv("data.csv", header=True, inferSchema=True)
```

### Viewing DataFrames

```python
# Display first N rows (default 20)
df.show(5)

# Display in table format with more width
df.show(5, truncate=False)

# Get schema (column names and types)
df.printSchema()

# Get column names
df.columns

# Count rows
df.count()
```

---

## Reading Data

### CSV Files

```python
df = spark.read.csv(
    "data.csv",
    header=True,           # First row contains column names
    inferSchema=True,      # Automatically detect column types
    delimiter=",",         # Field separator (default is comma)
    encoding="utf-8"       # File encoding
)
```

### JSON Files

```python
# Single JSON object per line (most common)
df = spark.read.json("data.json")

# Multiple lines for single JSON object
df = spark.read.json("data.json", multiLine=True)
```

### Parquet Files

```python
# Parquet is columnar format, optimized for Spark
df = spark.read.parquet("data.parquet")
```

### Database Tables

```python
# Read from PostgreSQL
df = spark.read.jdbc(
    url="jdbc:postgresql://localhost:5432/mydb",
    table="customers",
    properties={
        "user": "postgres",
        "password": "password",
        "driver": "org.postgresql.Driver"
    }
)
```

---

## Transformations

Transformations are operations that modify data. They are **lazy** (not executed immediately).

### Common Transformations

```python
# Select specific columns
df_selected = df.select("name", "age")

# Filter rows matching a condition
df_filtered = df.filter(df.age > 30)
df_filtered = df.filter("age > 30")  # SQL syntax

# Add or modify columns
df_new = df.withColumn("age_group", 
    when(df.age < 18, "teen")
    .when(df.age < 65, "adult")
    .otherwise("senior")
)

# Rename columns
df_renamed = df.withColumnRenamed("old_name", "new_name")

# Drop columns
df_dropped = df.drop("unwanted_column")

# Remove duplicates
df_unique = df.dropDuplicates()

# Sort data
df_sorted = df.sort("name", ascending=True)
df_sorted = df.sort(desc("salary"))  # Descending order

# Join two DataFrames
df_joined = df1.join(df2, df1.id == df2.customer_id, "inner")

# Group and aggregate
df_grouped = df.groupBy("department").agg(
    avg("salary").alias("avg_salary"),
    count("*").alias("count")
)

# Rename columns using map
df_renamed = df.toDF(*["name1", "name2", "name3"])

# Distinct values
df_distinct = df.select("category").distinct()
```

---

## Actions

Actions are operations that **actually execute** the computation and return results to the driver.

```python
# Display rows
df.show(10)

# Count rows
count = df.count()

# Get all data to driver (careful with large data!)
all_data = df.collect()

# Get first N rows
first_rows = df.take(10)

# Get column statistics
df.describe().show()  # Min, max, mean, stddev

# Write to file
df.write.csv("output.csv", header=True, mode="overwrite")
df.write.parquet("output.parquet", mode="overwrite")
df.write.json("output.json", mode="overwrite")

# Convert to Pandas (brings all data to driver)
pandas_df = df.toPandas()

# Collect with limit
limited_data = df.limit(100).collect()
```

---

## Common Operations

### Filtering

```python
# Single condition
df.filter(df.age > 25)

# Multiple conditions (AND)
df.filter((df.age > 25) & (df.salary > 50000))

# OR condition
df.filter((df.age > 65) | (df.salary > 100000))

# NOT condition
df.filter(~(df.age > 65))

# IN operator
df.filter(df.city.isin(["NYC", "LA", "SF"]))

# String operations
df.filter(df.name.like("A%"))  # Names starting with A
df.filter(df.email.contains("@gmail.com"))
```

### Aggregation

```python
# Sum
df.agg(sum("salary"))

# Average
df.agg(avg("age"))

# Count
df.agg(count("*"))

# Max/Min
df.agg(max("salary")).collect()[0][0]

# Multiple aggregations
df.agg({
    "salary": "sum",
    "age": "avg",
    "id": "count"
})

# Group and aggregate
df.groupBy("department").agg(
    sum("salary"),
    avg("age"),
    count("*")
).show()
```

### Joins

```python
# Inner join (only matching rows)
df_result = df1.join(df2, df1.id == df2.cust_id, "inner")

# Left join (all from left, matching from right)
df_result = df1.join(df2, df1.id == df2.cust_id, "left")

# Right join (all from right, matching from left)
df_result = df1.join(df2, df1.id == df2.cust_id, "right")

# Outer join (all from both)
df_result = df1.join(df2, df1.id == df2.cust_id, "outer")
```

### Window Functions

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, rank, dense_rank

# Rank employees by salary within department
window_spec = Window.partitionBy("department").orderBy(desc("salary"))

df_ranked = df.withColumn("rank", row_number().over(window_spec))
```

---

## Performance Tips

### 1. Cache Frequently Used DataFrames

```python
df = df.cache()  # Store in memory for faster access
```

### 2. Filter Early

```python
# GOOD: Filter first to reduce data
df = df.filter("age > 30").select("name", "salary")

# INEFFICIENT: Select first
df = df.select("name", "age", "salary").filter("age > 30")
```

### 3. Use Columnar Formats

```python
# Parquet is much faster than CSV for repeated access
df.write.parquet("data.parquet")
df = spark.read.parquet("data.parquet")
```

### 4. Avoid Collect on Large Data

```python
# DON'T: Brings entire dataset to driver memory
data = df.collect()  # Dangerous with large data!

# DO: Use show, limit, or perform operations in Spark
df.show(10)
df.limit(100).collect()
```

### 5. Repartition for Parallelism

```python
# Increase partitions for more parallel processing
df = df.repartition(100)

# Decrease partitions to reduce overhead
df = df.coalesce(1)
```

### 6. Use appropriate data types

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True)
])

df = spark.read.csv("data.csv", schema=schema)
```

---

## Example Workflow

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import desc, avg, count

# Initialize Spark
spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()

# Step 1: Read data
df = spark.read.csv("employees.csv", header=True, inferSchema=True)

# Step 2: Explore data
df.printSchema()
df.show(5)

# Step 3: Transform data
df = df.filter("age > 25")  # Filter: only employees over 25
df = df.select("name", "department", "salary")  # Select columns

# Step 4: Aggregate
summary = df.groupBy("department").agg(
    avg("salary").alias("avg_salary"),
    count("*").alias("employee_count")
).sort(desc("avg_salary"))

# Step 5: Display results
summary.show()

# Step 6: Save results
summary.write.csv("output.csv", header=True, mode="overwrite")

# Cleanup
spark.stop()
```

---

## Key Takeaways

1. **DataFrames** are distributed data structures for big data processing
2. **Transformations** are lazy (queued but not executed)
3. **Actions** trigger actual computation
4. **Filter early** to improve performance
5. **Use appropriate file formats** (Parquet for Spark, CSV for sharing)
6. **Always test** with sample data first
7. **Monitor logs** in `logs/pyspark_app.log`

---

Good luck with your PySpark learning journey!
