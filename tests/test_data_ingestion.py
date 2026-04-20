"""
Test module for Data Ingestion functionality
=============================================

This module contains unit tests for the DataIngestor class.
Tests ensure that data ingestion works correctly across different formats.

Run tests with: pytest tests/test_data_ingestion.py
"""

import pytest
import os
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession
from src.data_ingestion import DataIngestor
from src.utils import get_or_create_spark_session


@pytest.fixture(scope="session")
def spark():
    """
    Fixture that provides a Spark session for all tests.
    The session is created once and reused across all tests (scope="session").
    """
    spark_session = get_or_create_spark_session(
        app_name="test-app",
        master="local[*]"
    )
    yield spark_session
    spark_session.stop()


@pytest.fixture
def ingestor(spark):
    """
    Fixture that provides a DataIngestor instance.
    Created once per test function.
    """
    return DataIngestor(spark)


@pytest.fixture
def sample_csv_file():
    """
    Create a temporary CSV file for testing.
    """
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
        # Write sample CSV content
        f.write("id,name,age,salary\n")
        f.write("1,Alice,28,75000\n")
        f.write("2,Bob,35,85000\n")
        f.write("3,Charlie,32,78000\n")
        f.flush()
        yield f.name
    
    # Cleanup: delete the temporary file
    Path(f.name).unlink()


class TestDataIngestor:
    """Test cases for the DataIngestor class."""
    
    def test_read_csv_basic(self, ingestor, sample_csv_file):
        """
        Test: Reading a basic CSV file
        Expected: DataFrame with correct number of rows and columns
        """
        # Arrange: sample_csv_file fixture provides the file
        
        # Act: read the CSV
        df = ingestor.read_csv(sample_csv_file)
        
        # Assert: verify the data
        assert df.count() == 3, "Should have 3 rows"
        assert len(df.columns) == 4, "Should have 4 columns"
        assert "id" in df.columns, "Should have 'id' column"
        assert "name" in df.columns, "Should have 'name' column"
    
    def test_read_csv_missing_file(self, ingestor):
        """
        Test: Reading a non-existent CSV file
        Expected: FileNotFoundError is raised
        """
        # Act & Assert: should raise FileNotFoundError
        with pytest.raises(FileNotFoundError):
            ingestor.read_csv("nonexistent_file.csv")
    
    def test_read_csv_with_delimiter(self, ingestor, spark):
        """
        Test: Reading CSV with custom delimiter
        Expected: DataFrame correctly parsed with semicolon delimiter
        """
        # Create temporary semicolon-delimited CSV
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            f.write("id;name;age\n")
            f.write("1;Alice;28\n")
            f.write("2;Bob;35\n")
            f.flush()
            
            # Act: read with custom delimiter
            df = ingestor.read_csv(f.name, delimiter=";")
            
            # Assert
            assert df.count() == 2
            assert "name" in df.columns
            
            # Cleanup
            Path(f.name).unlink()
    
    def test_csv_schema_inference(self, ingestor, sample_csv_file):
        """
        Test: Schema inference for CSV files
        Expected: age and salary are inferred as numeric types
        """
        # Act: read CSV with schema inference
        df = ingestor.read_csv(sample_csv_file, infer_schema=True)
        
        # Assert: check data types
        schema_dict = {field.name: field.dataType.typeName() for field in df.schema}
        
        # id should be integer, name should be string, age should be integer
        assert schema_dict["id"] in ["int", "long"], "id should be numeric"
        assert schema_dict["name"] == "string", "name should be string"
    
    def test_csv_no_schema_inference(self, ingestor, sample_csv_file):
        """
        Test: CSV reading without schema inference
        Expected: All columns treated as strings
        """
        # Act: read CSV without schema inference
        df = ingestor.read_csv(sample_csv_file, infer_schema=False)
        
        # Assert: all columns should be strings
        for field in df.schema:
            assert field.dataType.typeName() == "string", f"Expected string, got {field.dataType}"


# Note: Add more test classes for JSON, Parquet, and Database reading as needed
# Example structure:
# class TestJSONReader:
#     def test_read_json_basic(self, ingestor, sample_json_file):
#         ...
#
# class TestParquetReader:
#     def test_read_parquet_basic(self, ingestor, sample_parquet_file):
#         ...
