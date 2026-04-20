"""
PySpark Data Ingestion Framework
==================================

A comprehensive framework for ingesting data from multiple sources (CSV, JSON, Parquet, Databases)
using Apache Spark. This package provides a modular architecture for data extraction, transformation,
and loading (ETL) operations.

Main Components:
- data_ingestion: Core module for ingesting data from various sources
- utils: Utility functions for logging, configuration, and validation
- transformations: Data transformation operations
"""

__version__ = "1.0.0"
__author__ = "Your Name"

from src.utils.logging_config import setup_logger
from src.utils.config_manager import ConfigManager

# Initialize logger for the package
logger = setup_logger(__name__)

__all__ = [
    "setup_logger",
    "ConfigManager",
]
