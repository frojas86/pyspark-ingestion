"""
Utility Functions for PySpark Data Ingestion Framework
========================================================

This module contains helper functions used across the framework:
- Spark session management
- Path validation
- Data validation
- Type conversion utilities
"""

import os
from pathlib import Path
from typing import Optional, Dict, Any
from pyspark.sql import SparkSession


def get_or_create_spark_session(
    app_name: str = "PySpark-DataIngestion",
    master: str = "local[*]",
    configs: Optional[Dict[str, str]] = None
) -> SparkSession:
    """
    Create or retrieve an existing SparkSession.
    
    A SparkSession is the entry point to PySpark functionality. This function ensures
    we don't create multiple sessions (which is inefficient). If one exists, we return it.
    
    Args:
        app_name (str): Name of the Spark application
        master (str): Master URL. "local[*]" uses all available cores on your machine
        configs (Optional[Dict[str, str]]): Additional Spark configuration key-value pairs
        
    Returns:
        SparkSession: Active Spark session
        
    Example:
        >>> spark = get_or_create_spark_session(app_name="MyApp")
        >>> df = spark.read.csv("data.csv", header=True)
    """
    # Create a SparkSession builder
    builder = SparkSession.builder.appName(app_name).master(master)
    
    # Apply additional configurations if provided
    if configs:
        for key, value in configs.items():
            builder = builder.config(key, value)
    
    # Return the active session or create a new one
    return builder.getOrCreate()


def validate_file_exists(file_path: str) -> bool:
    """
    Check if a file exists at the specified path.
    
    Args:
        file_path (str): Path to the file to validate
        
    Returns:
        bool: True if file exists, False otherwise
        
    Example:
        >>> if validate_file_exists("data/input.csv"):
        ...     print("File found!")
    """
    return Path(file_path).exists() and Path(file_path).is_file()


def create_directory_if_not_exists(directory_path: str) -> None:
    """
    Create a directory if it doesn't already exist.
    
    Args:
        directory_path (str): Path to the directory to create
        
    Example:
        >>> create_directory_if_not_exists("output/results")
    """
    Path(directory_path).mkdir(parents=True, exist_ok=True)


def get_file_extension(file_path: str) -> str:
    """
    Extract the file extension from a file path.
    
    Args:
        file_path (str): Path to the file
        
    Returns:
        str: File extension (e.g., 'csv', 'json', 'parquet')
        
    Example:
        >>> ext = get_file_extension("data.csv")
        >>> print(ext)  # Output: 'csv'
    """
    return Path(file_path).suffix.lstrip('.')
