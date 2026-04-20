# Project Structure Documentation

This document provides a detailed explanation of the project's directory structure and file purposes.

## Directory Tree

```
PySpark/
├── src/                          # Source code directory
│   ├── __init__.py              # Package initialization
│   ├── utils.py                 # Utility functions
│   ├── logging_config.py        # Logging configuration
│   ├── config_manager.py        # Configuration management
│   ├── data_ingestion.py        # Data ingestion classes
│   └── transformations.py       # Data transformation utilities
│
├── config/                       # Configuration directory
│   └── settings.yaml            # Application configuration file
│
├── data/                        # Data directory
│   ├── input/                   # Input data files
│   ├── output/                  # Processed output files
│   └── archive/                 # Archived data files
│
├── examples/                    # Example scripts
│   ├── 01_csv_ingestion.py     # CSV reading example
│   ├── 02_multiple_sources.py  # Multiple data sources example
│   ├── 03_aggregation.py       # Data aggregation example
│   └── 04_database_connection.py # Database connection example
│
├── tests/                       # Test directory (future)
│   └── test_data_ingestion.py  # Unit tests (to be implemented)
│
├── docs/                        # Documentation directory
│   ├── README.md               # Project overview and guide
│   ├── CONCEPTS.md             # PySpark concepts explained
│   ├── DATA_SOURCES.md         # Data source setup guide
│   └── PROJECT_STRUCTURE.md    # This file
│
├── logs/                        # Log files (created at runtime)
│   └── pyspark_app.log        # Application logs
│
├── requirements.txt            # Python package dependencies
├── setup.py                    # Package setup file
├── .gitignore                 # Git ignore rules
└── LICENSE                    # Project license
```

---

## Directory Details

### `src/` - Source Code Directory

This is the main package containing all reusable framework code.

#### `src/__init__.py`
- Package initialization file
- Imports main classes and functions
- Makes the src directory a Python package

#### `src/utils.py`
**Purpose**: Common utility functions used across the project

**Key Functions**:
- `get_or_create_spark_session()`: Create or retrieve SparkSession
- `validate_file_exists()`: Verify file existence
- `create_directory_if_not_exists()`: Create directories as needed
- `get_file_extension()`: Extract file type from path

**Dependencies**: `pathlib`, `pyspark.sql`

#### `src/logging_config.py`
**Purpose**: Centralized logging configuration

**Key Functions**:
- `setup_logger()`: Configure and return a logger instance

**Features**:
- Console output for immediate feedback
- File output for historical records
- Rotating file handler to manage log size
- Formatted with timestamp, logger name, level, and message

**Log Location**: `logs/pyspark_app.log`

#### `src/config_manager.py`
**Purpose**: Load and manage configuration from YAML/JSON files

**Key Class**: `ConfigManager`

**Methods**:
- `load_config()`: Load configuration from file
- `get()`: Retrieve configuration values (supports dot notation)
- `set()`: Set configuration values
- `get_all()`: Get entire configuration

**Example**:
```python
config = ConfigManager("config/settings.yaml")
host = config.get("database.postgresql.host")
```

#### `src/data_ingestion.py`
**Purpose**: Main data ingestion functionality

**Key Class**: `DataIngestor`

**Methods**:
- `read_csv()`: Read CSV files
- `read_json()`: Read JSON files
- `read_parquet()`: Read Parquet files
- `read_from_jdbc()`: Read from databases
- `read_auto()`: Auto-detect format and read

#### `src/transformations.py`
**Purpose**: Common data transformation operations

**Key Class**: `DataTransformer`

**Static Methods**:
- `select_columns()`: Choose specific columns
- `filter_rows()`: Filter based on conditions
- `rename_columns()`: Rename columns
- `drop_duplicates()`: Remove duplicates
- `group_and_aggregate()`: Group and summarize
- `sort()`: Sort by columns
- `join_dataframes()`: Join two DataFrames
- `get_basic_statistics()`: Display statistics

---

### `config/` - Configuration Directory

#### `config/settings.yaml`
Main configuration file controlling application behavior

**Sections**:
- `database`: Database connection settings for different DBMSs
- `spark`: Spark session configuration
- `data`: Data file paths
- `csv`: CSV-specific settings
- `logging`: Logging configuration
- `features`: Feature flags

**Typical Usage**:
```python
config = ConfigManager("config/settings.yaml")
spark_settings = config.get("spark")
```

---

### `data/` - Data Directory

Organized location for all data files

#### `data/input/`
**Purpose**: Store input data files

**File Types**:
- CSV files
- JSON files
- Parquet files
- Text files

**Naming Convention**: Use descriptive names
```
data/input/
├── customers.csv
├── orders.json
├── transactions.parquet
└── sample_data.csv
```

#### `data/output/`
**Purpose**: Store processed results

**Organization**: Group by processing date or type
```
data/output/
├── 2024-01-15/
│   ├── cleaned_data.csv
│   └── aggregated_stats.csv
└── reports/
    └── summary.json
```

#### `data/archive/`
**Purpose**: Store old or historical data

**Organization**: By date or source
```
data/archive/
├── 2023/
│   └── monthly_data.csv
└── old_exports/
    └── legacy_data.json
```

---

### `examples/` - Example Scripts

Ready-to-run demonstrations of framework capabilities.

#### `01_csv_ingestion.py`
**Demonstrates**:
- CSV file reading
- Data exploration (schema, row count)
- Basic transformations
- Saving processed data

**When to Use**: Learning CSV ingestion and basic Spark operations

**Run**: `python examples/01_csv_ingestion.py`

#### `02_multiple_sources.py`
**Demonstrates**:
- Reading from CSV, JSON, Parquet
- Joining data from multiple sources
- Combining datasets

**When to Use**: When data is in different formats

**Run**: `python examples/02_multiple_sources.py`

#### `03_aggregation.py`
**Demonstrates**:
- Grouping data
- Aggregation operations
- Statistical summaries

**When to Use**: Creating reports and summaries

**Run**: `python examples/03_aggregation.py`

#### `04_database_connection.py`
**Demonstrates**:
- Connecting to databases
- Reading table data
- Writing results back

**When to Use**: Working with database sources

**Run**: `python examples/04_database_connection.py`

---

### `tests/` - Test Directory

Location for unit tests and integration tests.

**Structure**:
```
tests/
├── test_data_ingestion.py       # Tests for DataIngestor class
├── test_transformations.py      # Tests for DataTransformer class
├── test_config_manager.py       # Tests for ConfigManager class
└── test_utils.py                # Tests for utility functions
```

**Running Tests**:
```bash
# Using pytest
pytest tests/

# Run specific test file
pytest tests/test_data_ingestion.py

# Run with verbose output
pytest tests/ -v
```

**Example Test**:
```python
import pytest
from src.data_ingestion import DataIngestor

def test_read_csv_file_exists():
    # Arrange
    spark = get_or_create_spark_session()
    ingestor = DataIngestor(spark)
    
    # Act & Assert
    with pytest.raises(FileNotFoundError):
        ingestor.read_csv("nonexistent.csv")
```

---

### `docs/` - Documentation Directory

Comprehensive project documentation.

#### `README.md`
Main documentation file with:
- Project overview
- Installation instructions
- Quick start guide
- Module documentation
- Best practices
- Troubleshooting

#### `CONCEPTS.md`
Educational document covering:
- PySpark fundamentals
- DataFrame concepts
- Transformations vs Actions
- Common operations
- Performance tips

#### `DATA_SOURCES.md`
Guide for working with different data sources:
- CSV setup and examples
- JSON working patterns
- Parquet usage
- Database connections
- Cloud storage integration

#### `PROJECT_STRUCTURE.md`
This file - explains directory organization

---

### `logs/` - Log Directory

**Created At Runtime**

Contains all application logs:
- `pyspark_app.log`: Main application log
- Rotating backup files (logs rotate when reaching max size)

**Log Levels**:
- DEBUG: Detailed diagnostic information
- INFO: General informational messages
- WARNING: Warning messages
- ERROR: Error messages
- CRITICAL: Critical errors

---

## Configuration Files

### `requirements.txt`
Python package dependencies:
```
pyspark>=3.0.0
pyyaml>=5.4
```

**Install**: `pip install -r requirements.txt`

### `setup.py`
Package setup and distribution configuration:
- Package metadata
- Dependencies
- Installation instructions

**Install Package**: `pip install -e .`

### `.gitignore`
Specifies files to exclude from version control:
- `logs/` - Don't commit log files
- `data/output/` - Don't commit generated data
- `__pycache__/` - Don't commit Python cache
- `.pytest_cache/` - Don't commit test cache

---

## File Organization Best Practices

### Input Data Organization
```
data/input/
├── 2024-01-15/
│   ├── daily_sales.csv
│   └── customer_updates.json
├── 2024-01-16/
│   ├── daily_sales.csv
│   └── customer_updates.json
└── current/
    ├── reference_data.csv
    └── lookup_tables.parquet
```

### Output Data Organization
```
data/output/
├── processed/
│   ├── cleaned_sales.parquet
│   └── customer_profiles.csv
├── reports/
│   ├── daily_summary.json
│   └── monthly_report.html
└── backups/
    └── 2024-01-15_backup.parquet
```

### Script Organization
```
examples/  # Learning examples
└── [script_name].py

scripts/   # Production scripts (add this directory)
├── daily_etl.py
├── weekly_report.py
└── monthly_analysis.py
```

---

## Typical Workflow

### 1. Development
```
1. Place sample data in data/input/
2. Run examples/ scripts to understand framework
3. Modify examples for your data structure
4. Check logs/pyspark_app.log for issues
```

### 2. Production
```
1. Create scripts in a scripts/ directory
2. Configure settings.yaml for your environment
3. Set up scheduler (cron, airflow, etc.)
4. Monitor logs and outputs
```

### 3. Maintenance
```
1. Archive completed data to data/archive/
2. Clean up old logs
3. Update configuration as needed
4. Keep tests up to date
```

---

## Adding New Features

### New Data Source Support
1. Add read method to `src/data_ingestion.py`
2. Add example in `examples/`
3. Document in `docs/DATA_SOURCES.md`

### New Transformations
1. Add method to `src/transformations.py`
2. Include example usage in docstring
3. Add test in `tests/test_transformations.py`

### Configuration Changes
1. Update `config/settings.yaml`
2. Update `src/config_manager.py` schema if needed
3. Document changes in `docs/`

---

This structured approach makes the project:
- **Maintainable**: Clear organization and file purposes
- **Scalable**: Easy to add new features
- **Learnable**: Comprehensive documentation and examples
- **Professional**: Follows Python best practices

---

See README.md for the complete project guide.
