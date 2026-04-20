# Data Sources Guide

This document explains how to set up and configure different data sources for the PySpark Data Ingestion Framework.

## Table of Contents
1. [CSV Files](#csv-files)
2. [JSON Files](#json-files)
3. [Parquet Files](#parquet-files)
4. [Databases](#databases)
5. [Cloud Storage](#cloud-storage)
6. [Troubleshooting](#troubleshooting)

---

## CSV Files

### What is CSV?
CSV (Comma-Separated Values) is a plain text format for tabular data:

```csv
id,name,age,salary
1,Alice,28,75000
2,Bob,35,85000
3,Charlie,32,78000
```

### Reading CSV Files

```python
from src.data_ingestion import DataIngestor
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CSV-Example").master("local[*]").getOrCreate()
ingestor = DataIngestor(spark)

# Basic CSV reading
df = ingestor.read_csv("data/input/data.csv")

# With custom options
df = ingestor.read_csv(
    "data/input/data.csv",
    header=True,           # First row has column names
    delimiter=",",         # Field separator
    encoding="utf-8",      # File encoding
    infer_schema=True      # Auto-detect column types
)

# With semicolon delimiter
df = ingestor.read_csv("data/input/data.csv", delimiter=";")
```

### Creating Sample CSV

Create `data/input/sample.csv`:
```
id,name,email,age,salary
1,Alice Johnson,alice@example.com,28,75000
2,Bob Smith,bob@example.com,35,85000
3,Charlie Brown,charlie@example.com,32,78000
```

### CSV Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| Schema errors | All columns treated as strings | Set `infer_schema=True` |
| Encoding errors | File not in UTF-8 | Specify encoding: `encoding="latin-1"` |
| Extra columns | Different delimiter than expected | Specify: `delimiter=";"` |
| Null values | Missing fields | Spark auto-detects nulls |

---

## JSON Files

### What is JSON?
JSON (JavaScript Object Notation) is a hierarchical format:

```json
{"id": 1, "name": "Alice", "age": 28, "salary": 75000}
{"id": 2, "name": "Bob", "age": 35, "salary": 85000}
{"id": 3, "name": "Charlie", "age": 32, "salary": 78000}
```

### Reading JSON Files

```python
# One JSON object per line (most common)
df = ingestor.read_json("data/input/data.json", multiline=False)

# Pretty-printed JSON (entire structure is one object)
df = ingestor.read_json("data/input/data.json", multiline=True)

# Nested JSON with auto schema detection
df = ingestor.read_json("data/input/nested.json")
```

### Creating Sample JSON

Create `data/input/sample.json`:
```json
{"id": 1, "name": "Alice", "email": "alice@example.com", "age": 28, "salary": 75000}
{"id": 2, "name": "Bob", "email": "bob@example.com", "age": 35, "salary": 85000}
{"id": 3, "name": "Charlie", "email": "charlie@example.com", "age": 32, "salary": 78000}
```

### Nested JSON Example

```json
{
  "customer": {
    "id": 1,
    "name": "Alice",
    "contact": {
      "email": "alice@example.com",
      "phone": "555-1234"
    }
  },
  "orders": [
    {"order_id": 101, "amount": 250},
    {"order_id": 102, "amount": 500}
  ]
}
```

### Reading Nested Data

```python
df = ingestor.read_json("nested.json", multiline=True)

# Access nested columns using dot notation
df.select("customer.name", "customer.contact.email").show()

# Explode arrays
from pyspark.sql.functions import explode
df_exploded = df.select("customer.id", explode("orders").alias("order"))
```

---

## Parquet Files

### What is Parquet?
Parquet is a columnar format optimized for Spark:
- **Faster**: Column-based compression
- **Type-safe**: Preserves data types
- **Efficient**: Reduced storage and I/O

### Reading Parquet Files

```python
# Read Parquet file
df = ingestor.read_parquet("data/input/data.parquet")

# Parquet preserves all type information
df.printSchema()  # Shows correct types
```

### Writing to Parquet

```python
# First read from CSV
df = ingestor.read_csv("data/input/data.csv")

# Write to Parquet
df.write.parquet(
    "data/output/data.parquet",
    mode="overwrite"  # Overwrite if exists
)

# Read it back (formats and types are preserved!)
df_from_parquet = spark.read.parquet("data/output/data.parquet")
```

### Best Practice: CSV to Parquet Conversion

```python
# Step 1: Read from CSV (slow)
df = ingestor.read_csv("data/input/large_file.csv")

# Step 2: Write to Parquet (one-time conversion)
df.write.parquet("data/converted/large_file.parquet")

# Step 3: Use Parquet from now on (fast)
df = spark.read.parquet("data/converted/large_file.parquet")
```

---

## Databases

### PostgreSQL

**Setup**:
1. Install PostgreSQL: https://www.postgresql.org/download/
2. Install JDBC driver: 
   ```bash
   pip install psycopg2-binary
   ```

**Configuration** in `config/settings.yaml`:
```yaml
database:
  postgresql:
    host: localhost
    port: 5432
    database: my_database
    user: postgres
    password: my_password
    driver: org.postgresql.Driver
    url: jdbc:postgresql://localhost:5432/my_database
```

**Usage**:
```python
config = ConfigManager("config/settings.yaml")
db_config = config.get("database.postgresql")

df = ingestor.read_from_jdbc(
    url=db_config["url"],
    table="customers",
    properties={
        "user": db_config["user"],
        "password": db_config["password"],
        "driver": db_config["driver"]
    }
)
```

### MySQL

**Setup**:
```bash
pip install mysql-connector-python
```

**Configuration**:
```yaml
database:
  mysql:
    host: localhost
    port: 3306
    database: my_database
    user: root
    password: my_password
    driver: com.mysql.jdbc.Driver
    url: jdbc:mysql://localhost:3306/my_database
```

### SQL Server

**Setup**:
```bash
pip install pyodbc
```

**Configuration**:
```yaml
database:
  sqlserver:
    host: localhost
    port: 1433
    database: my_database
    user: sa
    password: my_password
    driver: com.microsoft.sqlserver.jdbc.SQLServerDriver
    url: jdbc:sqlserver://localhost:1433;databaseName=my_database
```

### Reading from Database

```python
# Read entire table
df = ingestor.read_from_jdbc(
    url="jdbc:postgresql://localhost:5432/mydb",
    table="large_table",
    properties={"user": "postgres", "password": "pass", ...}
)

# For large tables, use partitioning
df = spark.read.jdbc(
    url="jdbc:postgresql://localhost:5432/mydb",
    table="large_table",
    column="id",  # Column to partition on
    lowerBound=1,  # Minimum value
    upperBound=1000000,  # Maximum value
    numPartitions=10,  # Number of partitions
    properties={"user": "postgres", "password": "pass", ...}
)
```

### Writing to Database

```python
# Write DataFrame to database table
df.write.jdbc(
    url="jdbc:postgresql://localhost:5432/mydb",
    table="result_table",
    mode="overwrite",  # Options: "append", "ignore", "error"
    properties={"user": "postgres", "password": "pass", ...}
)
```

### Testing Database Connection

```python
from src.logging_config import setup_logger

logger = setup_logger(__name__)

try:
    df = ingestor.read_from_jdbc(
        url=url,
        table="test_table",
        properties=properties
    )
    logger.info(f"Successfully connected. Found {df.count()} rows.")
except Exception as e:
    logger.error(f"Connection failed: {e}")
```

---

## Cloud Storage

### AWS S3

**Requirements**:
```bash
pip install s3fs
```

**Configuration**:
```python
# Set AWS credentials
spark = SparkSession.builder \
    .appName("S3-Example") \
    .master("local[*]") \
    .config("spark.hadoop.fs.s3a.access.key", "YOUR_ACCESS_KEY") \
    .config("spark.hadoop.fs.s3a.secret.key", "YOUR_SECRET_KEY") \
    .getOrCreate()

# Read from S3
df = spark.read.csv("s3a://my-bucket/data/file.csv", header=True)
```

### Google Cloud Storage

**Requirements**:
```bash
pip install google-cloud-storage
```

**Configuration**:
```python
spark = SparkSession.builder \
    .appName("GCS-Example") \
    .master("local[*]") \
    .getOrCreate()

# Read from GCS
df = spark.read.csv("gs://my-bucket/data/file.csv", header=True)
```

### Azure Blob Storage

**Requirements**:
```bash
pip install azure-storage-blob
```

**Configuration**:
```python
spark = SparkSession.builder \
    .appName("Azure-Example") \
    .master("local[*]") \
    .config("fs.azure.account.key.myaccount.blob.core.windows.net", "YOUR_ACCESS_KEY") \
    .getOrCreate()

# Read from Azure
df = spark.read.csv("wasbs://container@myaccount.blob.core.windows.net/data/file.csv", header=True)
```

---

## Troubleshooting

### CSV Encoding Issues

```python
# Try different encodings
encodings = ["utf-8", "latin-1", "iso-8859-1", "cp1252"]

for enc in encodings:
    try:
        df = ingestor.read_csv("data.csv", encoding=enc)
        print(f"Success with {enc}")
        break
    except Exception as e:
        print(f"Failed with {enc}: {e}")
```

### JSON Large Arrays

```python
# JSON file with large arrays might cause memory issues
# Solution: Use streaming or process in batches

# Alternative: Read JSON Lines format (one object per line)
df = spark.read.json("data.jsonl")
```

### Database Connection Timeout

```python
# Add timeout configuration
properties = {
    "user": "postgres",
    "password": "password",
    "driver": "org.postgresql.Driver",
    "connectTimeout": "30",  # 30 seconds
    "socketTimeout": "60"    # 60 seconds
}
```

### Out of Memory with Large Files

```python
# Solution 1: Use Parquet instead of CSV
# Solution 2: Partition the file
# Solution 3: Increase executor memory in settings.yaml

# Solution 4: Use incremental reading for databases
df = spark.read.jdbc(
    url=url,
    table="large_table",
    column="id",
    lowerBound=1,
    upperBound=1000000,
    numPartitions=100,  # More partitions = less memory per partition
    properties=properties
)
```

---

## Summary Table

| Format | Read Speed | Write Speed | Use When |
|--------|-----------|------------|----------|
| CSV | Slow | Medium | Sharing data, one-time reads |
| JSON | Medium | Medium | Hierarchical data, APIs |
| Parquet | Fast | Medium | Repeated analysis, storage |
| Database | Varies | Medium | Real-time data, large datasets |
| Cloud | Varies | Varies | Scalable, cost-effective storage |

---

For more details, see the main README.md and example scripts.
