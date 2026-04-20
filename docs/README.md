# PySpark Data Ingestion Framework - Project Documentation

## Table of Contents
1. [Project Overview](#project-overview)
2. [Project Structure](#project-structure)
3. [Installation & Setup](#installation--setup)
4. [Key Concepts](#key-concepts)
5. [Quick Start](#quick-start)
6. [Module Documentation](#module-documentation)
7. [Examples](#examples)
8. [Configuration](#configuration)
9. [Troubleshooting](#troubleshooting)
10. [Best Practices](#best-practices)

---

## Project Overview

This is a **PySpark Data Ingestion Framework** designed for beginners to learn and implement data integration pipelines. It provides a modular, well-documented approach to:

- **Read data** from multiple sources (CSV, JSON, Parquet, Databases)
- **Transform data** (filtering, grouping, aggregation, joining)
- **Analyze data** using Spark's distributed processing capabilities
- **Export results** to various formats

### Why PySpark?

PySpark is the Python API for Apache Spark, a powerful distributed computing framework:
- **Handles big data**: Process data larger than your computer's RAM
- **Fast processing**: Uses parallel computation across multiple cores/nodes
- **Multiple data sources**: Read from files, databases, cloud storage, etc.
- **Built-in ML**: Has machine learning libraries for predictive analytics

---

## Project Structure

```
PySpark/
├── src/                          # Main source code directory
│   ├── __init__.py              # Package initialization
│   ├── utils.py                 # Utility functions (Spark setup, file validation)
│   ├── logging_config.py        # Logging configuration
│   ├── config_manager.py        # Configuration file management
│   ├── data_ingestion.py        # Data ingestion from various sources
│   └── transformations.py       # Data transformation operations
│
├── config/                       # Configuration files
│   └── settings.yaml            # Application settings (database, Spark config)
│
├── data/                        # Data directory
│   ├── input/                   # Input data files (CSV, JSON, etc.)
│   ├── output/                  # Processed output files
│   └── archive/                 # Archived/historical data
│
├── examples/                    # Example scripts demonstrating usage
│   ├── 01_csv_ingestion.py     # CSV file reading example
│   ├── 02_multiple_sources.py  # Reading from multiple data sources
│   ├── 03_aggregation.py       # Data aggregation and grouping
│   └── 04_database_connection.py # Database connectivity
│
├── tests/                       # Unit tests (to be implemented)
│
├── docs/                        # Documentation files
│   └── README.md               # This file
│
├── requirements.txt            # Python package dependencies
├── setup.py                    # Package setup file
└── .gitignore                 # Git ignore rules
```

### Directory Purposes

- **src/**: Core business logic and framework code
- **config/**: Environment-specific settings (update for your needs)
- **data/**: Input files and results (organize by date/source)
- **examples/**: Ready-to-run demonstrations of framework capabilities
- **tests/**: Automated tests for reliability
- **docs/**: Project documentation and guides

---

## Installation & Setup

### Prerequisites

- Python 3.7 or higher
- Java compiler (Spark requires Java)

### Step 1: Install Dependencies

Open a terminal in the project directory and run:

```bash
pip install -r requirements.txt
```

This installs:
- **pyspark**: The Spark framework
- **pyyaml**: For reading YAML configuration files
- Other utilities

### Step 2: Create Sample Data Directory

```bash
mkdir -p data/input
mkdir -p data/output
```

### Step 3: Prepare Sample Data

Create a sample CSV file at `data/input/sample_data.csv`:

```csv
id,name,age,salary,department
1,Alice,28,75000,Engineering
2,Bob,35,85000,Sales
3,Charlie,32,78000,Engineering
4,Diana,29,72000,HR
5,Eve,40,92000,Sales
```

### Step 4: Run Your First Example

```bash
python examples/01_csv_ingestion.py
```

You should see:
- Application startup logs
- Data overview (row count, schema)
- Processed data saved to `data/output/`

---

## Key Concepts

### 1. SparkSession
The entry point to PySpark functionality. Think of it as your "connection" to the Spark engine.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("MyApp") \
    .master("local[*]") \
    .getOrCreate()
```

### 2. DataFrame
A distributed collection of data organized into named columns. Similar to Pandas DataFrames but optimized for big data.

```python
# Create or read a DataFrame
df = spark.read.csv("data.csv", header=True)

# Display first 5 rows
df.show(5)

# Get row count
df.count()

# Get schema (column names and types)
df.printSchema()
```

### 3. Lazy Evaluation
Spark doesn't execute operations immediately. Operations are queued until you call an **action**:

```python
# Transformations (lazy - not executed yet)
df_filtered = df.filter("age > 30")

# Actions (actually execute the computation)
df_filtered.show()      # Display results
df_filtered.count()     # Count rows
df_filtered.collect()   # Get all data to driver (use carefully with large data!)
```

### 4. Partitions
Data is divided into partitions for parallel processing. More partitions = more parallelism but more overhead.

### 5. Driver and Executors
- **Driver**: The main process that orchestrates work
- **Executors**: Worker processes that perform actual computation

---

## Quick Start

### Running Your First Data Ingestion

1. **Create a CSV file** in `data/input/my_data.csv`

2. **Write a simple script** (or use `examples/01_csv_ingestion.py`):

```python
from pyspark.sql import SparkSession
from src.data_ingestion import DataIngestor

# Create Spark session
spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()

# Ingest data
ingestor = DataIngestor(spark)
df = ingestor.read_csv("data/input/my_data.csv")

# Show data
df.show()
df.printSchema()

# Do some analysis
print(f"Total rows: {df.count()}")
print(f"Columns: {df.columns}")

spark.stop()
```

3. **Run the script**:

```bash
python your_script.py
```

---

## Module Documentation

### src/utils.py
Utility functions for common operations:
- `get_or_create_spark_session()`: Create or retrieve Spark session
- `validate_file_exists()`: Check if file exists
- `create_directory_if_not_exists()`: Create directories
- `get_file_extension()`: Extract file type

### src/logging_config.py
Logging setup for debugging and monitoring:
- `setup_logger()`: Configure logger with console and file output
- Logs saved to `logs/pyspark_app.log`

### src/config_manager.py
Configuration file management:
- Load settings from YAML/JSON files
- Get configuration values with dot notation
- Set configuration values dynamically

**Example**:
```python
from src.config_manager import ConfigManager

config = ConfigManager("config/settings.yaml")
host = config.get("database.postgresql.host", "localhost")
port = config.get("database.postgresql.port", 5432)
```

### src/data_ingestion.py
Main data reading functionality:
- `read_csv()`: Read CSV files
- `read_json()`: Read JSON files
- `read_parquet()`: Read Parquet files
- `read_from_jdbc()`: Read from databases
- `read_auto()`: Auto-detect format and read

**Example**:
```python
ingestor = DataIngestor(spark)

# Read CSV
df_csv = ingestor.read_csv("data.csv", delimiter=",")

# Read JSON
df_json = ingestor.read_json("data.json")

# Read from database
df_db = ingestor.read_from_jdbc(
    url="jdbc:postgresql://localhost:5432/mydb",
    table="customers",
    properties={"user": "postgres", "password": "pass"}
)
```

### src/transformations.py
Data transformation operations:
- `select_columns()`: Choose specific columns
- `filter_rows()`: Filter data by condition
- `rename_columns()`: Rename columns
- `drop_duplicates()`: Remove duplicate rows
- `group_and_aggregate()`: Group and summarize data
- `sort()`: Sort data
- `join_dataframes()`: Join two DataFrames
- `get_basic_statistics()`: Display data statistics

**Example**:
```python
from src.transformations import DataTransformer

# Select specific columns
df = DataTransformer.select_columns(df, ["id", "name", "email"])

# Filter adults
df = DataTransformer.filter_rows(df, "age >= 18")

# Group by department and calculate average salary
df = DataTransformer.group_and_aggregate(
    df,
    group_by_columns=["department"],
    agg_operations={"salary": "avg"}
)
```

---

## Examples

### Example 1: CSV Data Ingestion (`01_csv_ingestion.py`)
Demonstrates:
- Reading CSV files
- Viewing data structure and content
- Basic data display

**Run**:
```bash
python examples/01_csv_ingestion.py
```

### Example 2: Multiple Data Sources (`02_multiple_sources.py`)
Demonstrates:
- Reading from CSV, JSON, and Parquet
- Joining data from multiple sources
- Saving results

### Example 3: Data Aggregation (`03_aggregation.py`)
Demonstrates:
- Grouping data
- Calculating aggregate statistics
- Sorting results

### Example 4: Database Connection (`04_database_connection.py`)
Demonstrates:
- Connecting to databases via JDBC
- Reading table data
- Writing processed data back to database

---

## Configuration

### settings.yaml

The `config/settings.yaml` file controls application behavior:

```yaml
database:
  postgresql:
    host: localhost
    port: 5432
    database: my_database
    user: postgres
    password: your_password

spark:
  app_name: PySpark-DataIngestion
  master: local[*]
  executor_memory: 4g
  
data:
  input_path: ./data/input
  output_path: ./data/output
```

**Modify for your environment**:
- Update database credentials
- Adjust Spark memory settings
- Change data paths as needed

---

## Troubleshooting

### Issue: "Java not found"
**Solution**: Install Java Development Kit (JDK)
- Java is required for Spark
- Download from [oracle.com](https://www.oracle.com/java/) or use `apt-get install openjdk-11-jdk`

### Issue: "File not found error"
**Solution**: 
- Check file paths (use absolute paths if relative paths fail)
- Verify file exists: `ls data/input/`
- Check file permissions

### Issue: "No module named 'pyspark'"
**Solution**: Install PySpark
```bash
pip install pyspark
```

### Issue: Memory errors with large data
**Solution**:
- Increase executor memory in `config/settings.yaml`
- Use partitioning to process data in chunks
- Use `.take(n)` or `.show()` instead of `.collect()`

### Issue: Database connection fails
**Solution**:
- Verify database server is running
- Check credentials in `config/settings.yaml`
- Ensure JDBC driver is installed
- For PostgreSQL: `pip install psycopg2`

---

## Best Practices

### 1. **Always Stop Spark Sessions**
```python
try:
    # Your code here
    pass
finally:
    spark.stop()  # Always clean up
```

### 2. **Use Meaningful Column Names**
Avoid single letters; use descriptive names:
```python
# Good
df = df.withColumnRenamed("salary", "annual_salary")

# Avoid
df = df.withColumnRenamed("s", "x")
```

### 3. **Cache Data When Reusing**
If you use the same DataFrame multiple times:
```python
df = df.cache()  # Store in memory for faster access
```

### 4. **Use Filters Early**
Reduce data size as early as possible:
```python
# Good: Filter first
df = df.filter("age > 25")
df = df.select(["id", "name"])

# Less efficient: Select first
df = df.select(["id", "name", "age"])
df = df.filter("age > 25")
```

### 5. **Handle Errors Gracefully**
Always use try-except blocks:
```python
try:
    df = ingestor.read_csv("data.csv")
except FileNotFoundError:
    logger.error("File not found")
    sys.exit(1)
```

### 6. **Use Logging**
Log important operations:
```python
logger = setup_logger(__name__)
logger.info(f"Processing {df.count()} rows")
```

### 7. **Document Your Code**
Add comments explaining the "why" not just "what":
```python
# Filter to active users (deleted accounts cause data quality issues)
df = df.filter("status = 'active'")
```

### 8. **Test with Sample Data First**
```python
# Limit to first 1000 rows during development
df_sample = df.limit(1000)
```

---

## Next Steps

1. **Explore the examples**: Run each example script
2. **Prepare your data**: Create CSV files in `data/input/`
3. **Modify examples**: Adapt to your specific data structure
4. **Create pipelines**: Build ETL workflows for your needs
5. **Add error handling**: Make scripts production-ready
6. **Write tests**: Ensure reliability with unit tests

---

## Additional Resources

- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [PySpark API Documentation](https://spark.apache.org/docs/latest/api/python/)
- [DataFrame Operations](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.html)
- [SQL Functions Reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)

---

## Support

For issues or questions:
1. Check the Troubleshooting section above
2. Review the example scripts
3. Check Spark logs in `logs/pyspark_app.log`
4. Refer to official PySpark documentation

---

**Happy Learning with PySpark!** 🚀
