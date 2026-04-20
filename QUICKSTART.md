# Quick Start Guide

Get up and running with PySpark Data Ingestion in 5 minutes!

## Step 1: Install Dependencies (2 minutes)

Open a terminal in the project directory and run:

```bash
# Install required packages
pip install -r requirements.txt
```

**What this installs**:
- **pyspark**: The Spark framework
- **pyyaml**: For reading configuration files
- **pandas**: For data manipulation

## Step 2: Prepare Sample Data (1 minute)

Create a CSV file at `data/input/employees.csv`:

```csv
id,name,email,age,salary,department
1,Alice Johnson,alice@company.com,28,75000,Engineering
2,Bob Smith,bob@company.com,35,85000,Sales
3,Charlie Brown,charlie@company.com,32,78000,Engineering
4,Diana Prince,diana@company.com,29,72000,HR
5,Eve Wilson,eve@company.com,40,92000,Sales
```

## Step 3: Run Your First Example (2 minutes)

```bash
# Run the CSV ingestion example
python examples/01_csv_ingestion.py
```

You should see:
- ✅ Application start message
- ✅ Data loaded (row count and column names)
- ✅ Success message with output location
- ✅ Data saved to `data/output/`

## Common First Tasks

### Read a CSV File

```python
from pyspark.sql import SparkSession
from src.data_ingestion import DataIngestor
from src.logging_config import setup_logger

logger = setup_logger(__name__)

# Initialize Spark
spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()

# Ingest data
ingestor = DataIngestor(spark)
df = ingestor.read_csv("data/input/employees.csv")

# View data
df.show()
df.printSchema()

print(f"Total rows: {df.count()}")

# Cleanup
spark.stop()
```

### Filter and Transform Data

```python
from src.transformations import DataTransformer

# Filter: employees over 30 years old
df_filtered = DataTransformer.filter_rows(df, "age > 30")

# Select: specific columns
df_selected = DataTransformer.select_columns(
    df_filtered, 
    ["name", "salary", "department"]
)

# Sort: by salary (highest first)
df_sorted = DataTransformer.sort(
    df_selected,
    columns=["salary"],
    ascending=False
)

df_sorted.show()
```

### Group and Summarize

```python
# Calculate average salary by department
summary = DataTransformer.group_and_aggregate(
    df,
    group_by_columns=["department"],
    agg_operations={
        "salary": "avg",
        "id": "count"
    }
)

summary.show()
```

### Save Results

```python
# Save as CSV
df.write.csv(
    "data/output/results.csv",
    header=True,
    mode="overwrite"
)

# Save as Parquet (faster, more efficient)
df.write.parquet(
    "data/output/results.parquet",
    mode="overwrite"
)

# Save as JSON
df.write.json(
    "data/output/results.json",
    mode="overwrite"
)
```

## Key Files to Know

| File | Purpose |
|------|---------|
| `examples/01_csv_ingestion.py` | Start here - CSV reading |
| `examples/02_multiple_sources.py` | Reading multiple formats |
| `examples/03_aggregation.py` | Grouping and summaries |
| `config/settings.yaml` | Application configuration |
| `docs/README.md` | Full documentation |
| `docs/CONCEPTS.md` | Learn PySpark concepts |
| `docs/DATA_SOURCES.md` | Different data source setup |

## Troubleshooting

### "ModuleNotFoundError: No module named 'pyspark'"
```bash
pip install pyspark
```

### "Java not found"
Install Java Development Kit (JDK):
- Windows: Download from java.com or use `choco install openjdk`
- macOS: `brew install openjdk`
- Linux: `apt-get install openjdk-11-jdk`

### "File not found"
```python
# Check file exists
import os
print(os.path.exists("data/input/employees.csv"))

# Use absolute path if needed
df = ingestor.read_csv("C:/Projects/PySpark/data/input/employees.csv")
```

### "Out of memory"
- Use smaller sample for testing: `df.limit(1000)`
- Increase executor memory in `config/settings.yaml`
- Use Parquet instead of CSV for large files

## Next Steps

1. **Explore examples**: Run all 4 example scripts to learn
2. **Read documentation**: Start with `docs/README.md`
3. **Use your own data**: Replace sample data with your CSV/JSON
4. **Learn concepts**: Read `docs/CONCEPTS.md` for PySpark fundamentals
5. **Setup database**: See `docs/DATA_SOURCES.md` for database connections

## Project Structure Quick Reference

```
PySpark/
├── src/                    ← Core framework code
├── examples/               ← Ready-to-run examples
├── config/settings.yaml    ← Configuration
├── data/input/            ← Put your data here
├── data/output/           ← Results go here
└── docs/                  ← Full documentation

data/input/          ← Create sample CSV files here
┌─────────────────────────────┐
│ id | name    | age | salary │
├─────────────────────────────┤
│ 1  | Alice   | 28  | 75000  │
│ 2  | Bob     | 35  | 85000  │
└─────────────────────────────┘
   ↓
src/data_ingestion.py
   ↓
df = ingestor.read_csv("data/input/data.csv")
   ↓
src/transformations.py
   ↓
df = df.filter("age > 30")
   ↓
data/output/            ← Results saved here
```

## Tips for Beginners

1. **Use `df.show()`** to view your data after each operation
2. **Use `df.printSchema()`** to understand column names and types
3. **Start small** - test with a few rows first, then scale up
4. **Check logs** in `logs/pyspark_app.log` for errors
5. **Read docstrings** - each function has detailed documentation
6. **Use examples** as templates for your own code

## Common PySpark Commands Cheat Sheet

```python
# Show data
df.show(10)

# Show schema
df.printSchema()

# Count rows
df.count()

# Get columns
df.columns

# Select columns
df.select("col1", "col2")

# Filter rows
df.filter("age > 30")

# Group by
df.groupBy("department").count()

# Sort
df.sort("salary")

# Remove duplicates
df.dropDuplicates()

# Rename column
df.withColumnRenamed("old", "new")

# Add column
df.withColumn("new_col", df.salary * 1.1)

# Join dataframes
df1.join(df2, "id")

# Save CSV
df.write.csv("output.csv")

# Stop Spark
spark.stop()
```

## Getting Help

1. **Check docs/README.md** - Most questions answered there
2. **Review examples/** - See working code examples
3. **Check logs/pyspark_app.log** - Error messages help debug
4. **Read function docstrings** - Detailed docs in code
5. **Visit spark.apache.org** - Official PySpark documentation

---

**You're all set!** 🚀

Run `python examples/01_csv_ingestion.py` and see your first PySpark program in action!
