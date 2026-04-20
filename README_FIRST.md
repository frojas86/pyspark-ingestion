# PySpark Data Ingestion Framework
## Beginner's Guide Summary

Welcome! This document provides an overview of what you have and how to get started.

---

## What You Have

A complete, production-ready **PySpark Data Ingestion Framework** with:

✅ **Core Framework** (in `src/`)
- Data ingestion from CSV, JSON, Parquet, Databases
- Data transformations (filtering, grouping, joining, etc.)
- Logging and configuration management
- Comprehensive error handling

✅ **Working Examples** (in `examples/`)
- 4 example scripts demonstrating key features
- Ready to run with sample data
- Each with full code comments explaining every line

✅ **Complete Documentation** (in `docs/`)
- README.md - Full project guide
- QUICKSTART.md - This file (5-minute setup)
- CONCEPTS.md - Learn PySpark from scratch
- PROJECT_STRUCTURE.md - How everything is organized
- DATA_SOURCES.md - Setup guide for different data sources

✅ **Configuration System**
- YAML configuration file (easy to update)
- Database connection settings
- Spark performance tuning options

✅ **Testing Setup**
- Unit test examples
- Ready to expand testing

---

## Getting Started in 5 Minutes

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Create Sample Data
Save as `data/input/employees.csv`:
```csv
id,name,age,salary,department
1,Alice,28,75000,Engineering
2,Bob,35,85000,Sales
3,Charlie,32,78000,Engineering
```

### 3. Run First Example
```bash
python examples/01_csv_ingestion.py
```

### 4. See Results
Check `data/output/` for processed data

---

## Key Concepts (Simple Explanation)

### SparkSession
Think of it as your "connection" to Spark:
```python
spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()
```

### DataFrame
A distributed spreadsheet or table:
```python
df = spark.read.csv("data.csv", header=True)
df.show()  # View data
```

### Transformations vs Actions
- **Transformations**: Operations you queue up (filter, select, group)
- **Actions**: Operations that actually execute (show, count, write)

```python
# Transformation (queued, not executed yet)
df_filtered = df.filter("age > 30")

# Action (actually executes and returns results)
df_filtered.show()  # Displays data
count = df_filtered.count()  # Returns count
```

---

## Project Structure

```
src/                          Main code
├── data_ingestion.py        Read CSV, JSON, Parquet, Databases
├── transformations.py       Filter, sort, group, join
├── config_manager.py        Load configuration from YAML
├── logging_config.py        Setup logging
└── utils.py                 Helper functions

examples/                     Ready-to-run examples
├── 01_csv_ingestion.py      Read and explore CSV files
├── 02_multiple_sources.py   Read multiple formats and join
├── 03_aggregation.py        Group and aggregate data
└── 04_database_connection.py Connect to databases

config/                      Settings
└── settings.yaml            Update database, paths, etc.

data/                        Your data files
├── input/                   Put CSV, JSON, Parquet here
└── output/                  Results saved here

docs/                        Full documentation
├── README.md               Complete project guide
├── CONCEPTS.md            Learn PySpark
├── DATA_SOURCES.md        Data source setup
└── PROJECT_STRUCTURE.md   Detailed structure explanation
```

---

## Core Modules Explained

### DataIngestor (src/data_ingestion.py)
Reads data from various sources:
```python
ingestor = DataIngestor(spark)

df = ingestor.read_csv("file.csv")          # CSV
df = ingestor.read_json("file.json")        # JSON
df = ingestor.read_parquet("file.parquet")  # Parquet
df = ingestor.read_from_jdbc(...)           # Database
```

### DataTransformer (src/transformations.py)
Transforms and analyzes data:
```python
# Filter
df = DataTransformer.filter_rows(df, "age > 25")

# Group and aggregate
df = DataTransformer.group_and_aggregate(
    df,
    group_by_columns=["department"],
    agg_operations={"salary": "avg"}
)

# Join
df_joined = DataTransformer.join_dataframes(df1, df2, on="id")
```

### ConfigManager (src/config_manager.py)
Load settings from YAML:
```python
config = ConfigManager("config/settings.yaml")
host = config.get("database.postgresql.host")
```

---

## Common Tasks

### Task 1: Read a CSV and View It
```python
from pyspark.sql import SparkSession
from src.data_ingestion import DataIngestor

spark = SparkSession.builder.appName("App").master("local[*]").getOrCreate()
ingestor = DataIngestor(spark)
df = ingestor.read_csv("data/input/data.csv")
df.show()
spark.stop()
```

### Task 2: Filter Data
```python
from src.transformations import DataTransformer

# Show employees over 30
df_over_30 = DataTransformer.filter_rows(df, "age > 30")
df_over_30.show()
```

### Task 3: Calculate Summary
```python
# Average salary by department
summary = df.groupBy("department").avg("salary")
summary.show()
```

### Task 4: Save Results
```python
# Save as CSV
df.write.csv("data/output/result.csv", header=True, mode="overwrite")

# Save as Parquet (faster)
df.write.parquet("data/output/result.parquet", mode="overwrite")
```

---

## What Each Example Does

| Example | What It Does | Demonstrates |
|---------|------------|--------------|
| 01_csv_ingestion | Reads CSV, shows data structure | Basic file reading |
| 02_multiple_sources | Reads CSV, JSON, Parquet and joins | Multiple formats |
| 03_aggregation | Groups and summarizes data | Aggregation operations |
| 04_database_connection | Connects to database and reads table | Database integration |

**Run any example**:
```bash
python examples/01_csv_ingestion.py
```

---

## Learning Path

**Beginner** → **Intermediate** → **Advanced**

### Beginner Phase (Day 1-2)
1. ✅ Install dependencies and run `make_sample_csv()` example
2. ✅ Read QUICKSTART.md (this file)
3. ✅ Run `examples/01_csv_ingestion.py`
4. ✅ Modify example to read your own CSV
5. ✅ Read docs/CONCEPTS.md

### Intermediate Phase (Day 3-5)
1. ✅ Run all 4 examples
2. ✅ Create your own script by modifying examples
3. ✅ Read docs/README.md in detail
4. ✅ Setup database connection (see docs/DATA_SOURCES.md)
5. ✅ Learn window functions and complex joins

### Advanced Phase (Week 2+)
1. ✅ Create production ETL pipelines
2. ✅ Optimize performance (partitioning, caching)
3. ✅ Setup error handling and monitoring
4. ✅ Write unit tests (examples in tests/)
5. ✅ Deploy to Spark cluster

---

## Important Files to Know

| File | Purpose | Read If... |
|------|---------|-----------|
| QUICKSTART.md | Quick start guide | You're new (you are here!) |
| examples/01_csv_ingestion.py | CSV reading example | You want to learn basics |
| docs/README.md | Complete documentation | You need detailed info |
| docs/CONCEPTS.md | Learn PySpark concepts | You're confused about something |
| config/settings.yaml | Application settings | You need to configure databases |

---

## Configuration (config/settings.yaml)

The main configuration file. Update before running:

```yaml
spark:
  executor_memory: 4g        # Memory for parallel processing
  default_parallelism: 8     # How much parallelism to use

database:
  postgresql:
    host: localhost          # Your database server
    port: 5432
    user: postgres           # Your username
    password: your_password  # Your password

data:
  input_path: ./data/input   # Where input files are
  output_path: ./data/output # Where results go
```

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| "No module named pyspark" | Run: `pip install pyspark` |
| "Java not found" | Install Java (required for Spark) |
| File not found error | Check file path exists; use absolute paths if needed |
| Memory errors | Reduce data size or increase executor_memory |
| Slow performance | Use Parquet instead of CSV, add more partitions |

See docs/README.md Troubleshooting section for more help.

---

## Quick Reference: Save Data in Different Formats

```python
# CSV (easiest to share)
df.write.csv("output.csv", header=True, mode="overwrite")

# Parquet (fast, efficient)
df.write.parquet("output.parquet", mode="overwrite")

# JSON (good for APIs)
df.write.json("output.json", mode="overwrite")

# Database
df.write.jdbc(url=..., table=..., mode=..., properties=...)

# Single file (combine partitions before saving)
df.coalesce(1).write.csv("output.csv", header=True, mode="overwrite")
```

---

## Next Steps

1. **Install**: `pip install -r requirements.txt`
2. **Create sample data**: Save CSV to `data/input/`
3. **Run example**: `python examples/01_csv_ingestion.py`
4. **Read docs**: Start with `docs/README.md`
5. **Experiment**: Modify examples for your own data
6. **Learn**: Read `docs/CONCEPTS.md` to understand PySpark better
7. **Build**: Create your own ETL scripts

---

## Need Help?

Check in this order:
1. **This file** - Quick answers
2. **docs/README.md** - Detailed documentation
3. **docs/CONCEPTS.md** - Learn PySpark
4. **logs/pyspark_app.log** - Error messages
5. **Example code** - Working demonstrations

---

## Key Takeaways

✅ You have a **complete framework** ready to use
✅ **No configuration needed** to get started with examples
✅ **Well-documented code** with comments explaining everything
✅ **4 working examples** showing different features
✅ **Comprehensive guides** in the docs/ folder
✅ **Organized structure** that's easy to understand and extend

**You're ready to start learning PySpark!** 🚀

Run your first script now:
```bash
python examples/01_csv_ingestion.py
```

Happy learning! 📚
