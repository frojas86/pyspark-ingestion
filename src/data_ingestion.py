"""
Data Ingestion Module
=====================

This module provides classes and functions for ingesting data from various sources
into PySpark DataFrames. It supports multiple data formats and sources:
- CSV files
- JSON files
- Parquet files
- Databases (using JDBC)
- Text files

A DataFrame is Spark's distributed data structure similar to a Pandas DataFrame
but optimized for large-scale data processing.
"""

from typing import Optional, Dict, Any
from pyspark.sql import SparkSession, DataFrame
from src.logging_config import setup_logger
from src.utils import validate_file_exists, get_file_extension

# Initialize logger for this module
logger = setup_logger(__name__)


class DataIngestor:
    """
    Main class for ingesting data from various sources into PySpark DataFrames.
    
    This class provides a unified interface for reading data from multiple formats,
    handling common issues like encoding, schema inference, and data validation.
    """
    
    def __init__(self, spark: SparkSession):
        """
        Initialize DataIngestor with a Spark session.
        
        Args:
            spark (SparkSession): Active Spark session
            
        Example:
            >>> from pyspark.sql import SparkSession
            >>> spark = SparkSession.builder.appName("MyApp").master("local[*]").getOrCreate()
            >>> ingestor = DataIngestor(spark)
        """
        self.spark = spark
        logger.info("DataIngestor initialized")
    
    # ==================== CSV Reader ====================
    
    def read_csv(
        self,
        file_path: str,
        header: bool = True,
        delimiter: str = ",",
        encoding: str = "utf-8",
        infer_schema: bool = True,
        **kwargs
    ) -> DataFrame:
        """
        Read a CSV file into a Spark DataFrame.
        
        CSV (Comma-Separated Values) is a common format for storing tabular data.
        
        Args:
            file_path (str): Path to the CSV file
            header (bool): Whether the first row contains column names (default: True)
            delimiter (str): Field delimiter in the CSV (default: ",")
            encoding (str): File encoding (default: "utf-8")
            infer_schema (bool): Automatically detect column types (default: True).
                                 If False, all columns are treated as strings.
            **kwargs: Additional options to pass to Spark's CSV reader
            
        Returns:
            DataFrame: Spark DataFrame containing the CSV data
            
        Raises:
            FileNotFoundError: If the file doesn't exist
            
        Example:
            >>> df = ingestor.read_csv("data/customers.csv", delimiter=";")
            >>> df.show()  # Display first 20 rows
            >>> df.printSchema()  # Show column names and types
        """
        # Validate that the file exists
        if not validate_file_exists(file_path):
            error_msg = f"CSV file not found: {file_path}"
            logger.error(error_msg)
            raise FileNotFoundError(error_msg)
        
        logger.info(f"Reading CSV file: {file_path}")
        
        try:
            # Use Spark's CSV reader to load the file
            df = self.spark.read.csv(
                file_path,
                header=header,
                delimiter=delimiter,
                inferSchema=infer_schema,
                encoding=encoding,
                **kwargs
            )
            
            logger.info(f"Successfully read CSV file. Rows: {df.count()}, Columns: {len(df.columns)}")
            return df
            
        except Exception as e:
            error_msg = f"Error reading CSV file {file_path}: {str(e)}"
            logger.error(error_msg)
            raise
    
    # ==================== JSON Reader ====================
    
    def read_json(
        self,
        file_path: str,
        multiline: bool = False,
        **kwargs
    ) -> DataFrame:
        """
        Read a JSON file (or directory) into a Spark DataFrame.
        
        JSON (JavaScript Object Notation) is a flexible, hierarchical data format.
        
        Args:
            file_path (str): Path to a JSON file or directory containing JSON files
            multiline (bool): If True, each line is a complete JSON object.
                             If False, the entire file is one JSON object (default: False)
            **kwargs: Additional options to pass to Spark's JSON reader
            
        Returns:
            DataFrame: Spark DataFrame containing the JSON data
            
        Raises:
            FileNotFoundError: If the file/directory doesn't exist
            
        Example:
            >>> # Single JSON object per line (most common format)
            >>> df = ingestor.read_json("data/logs.json", multiline=False)
            >>> 
            >>> # Multi-line JSON (nested structures)
            >>> df = ingestor.read_json("data/nested.json", multiline=True)
        """
        if not validate_file_exists(file_path):
            error_msg = f"JSON file not found: {file_path}"
            logger.error(error_msg)
            raise FileNotFoundError(error_msg)
        
        logger.info(f"Reading JSON file: {file_path}")
        
        try:
            df = self.spark.read.json(
                file_path,
                multiLine=multiline,
                **kwargs
            )
            
            logger.info(f"Successfully read JSON file. Rows: {df.count()}")
            return df
            
        except Exception as e:
            error_msg = f"Error reading JSON file {file_path}: {str(e)}"
            logger.error(error_msg)
            raise
    
    # ==================== Parquet Reader ====================
    
    def read_parquet(self, file_path: str) -> DataFrame:
        """
        Read a Parquet file into a Spark DataFrame.
        
        Parquet is a columnar storage format optimized for Spark processing.
        It's more efficient than CSV/JSON for large datasets and preserves
        data types and nested structures.
        
        Args:
            file_path (str): Path to a Parquet file or directory
            
        Returns:
            DataFrame: Spark DataFrame containing the Parquet data
            
        Raises:
            FileNotFoundError: If the file/directory doesn't exist
            
        Example:
            >>> df = ingestor.read_parquet("data/sales_data.parquet")
            >>> df.show()
        """
        if not validate_file_exists(file_path):
            error_msg = f"Parquet file not found: {file_path}"
            logger.error(error_msg)
            raise FileNotFoundError(error_msg)
        
        logger.info(f"Reading Parquet file: {file_path}")
        
        try:
            df = self.spark.read.parquet(file_path)
            logger.info(f"Successfully read Parquet file. Rows: {df.count()}")
            return df
            
        except Exception as e:
            error_msg = f"Error reading Parquet file {file_path}: {str(e)}"
            logger.error(error_msg)
            raise
    
    # ==================== Database Reader ====================
    
    def read_from_jdbc(
        self,
        url: str,
        table: str,
        properties: Dict[str, str],
    ) -> DataFrame:
        """
        Read data from a database using JDBC (Java Database Connectivity).
        
        JDBC allows Spark to connect to various databases like PostgreSQL, MySQL, Oracle, etc.
        
        Args:
            url (str): JDBC connection string.
                      Examples:
                        - PostgreSQL: "jdbc:postgresql://localhost:5432/mydatabase"
                        - MySQL: "jdbc:mysql://localhost:3306/mydatabase"
                        - SQL Server: "jdbc:sqlserver://localhost:1433;databaseName=mydatabase"
            table (str): Table name to read from
            properties (Dict[str, str]): Connection properties (username, password, driver, etc.)
                                        Minimum required: {"user": "username", "password": "password"}
            
        Returns:
            DataFrame: Spark DataFrame containing the data from the table
            
        Example:
            >>> properties = {
            ...     "user": "postgres",
            ...     "password": "mypassword",
            ...     "driver": "org.postgresql.Driver"
            ... }
            >>> df = ingestor.read_from_jdbc(
            ...     url="jdbc:postgresql://localhost:5432/mydb",
            ...     table="customers",
            ...     properties=properties
            ... )
        """
        logger.info(f"Reading from database table: {table}")
        
        try:
            df = self.spark.read.jdbc(
                url=url,
                table=table,
                properties=properties
            )
            
            logger.info(f"Successfully read from database. Rows: {df.count()}")
            return df
            
        except Exception as e:
            error_msg = f"Error reading from database table {table}: {str(e)}"
            logger.error(error_msg)
            raise
    
    # ==================== Auto Reader ====================
    
    def read_auto(self, file_path: str, **kwargs) -> DataFrame:
        """
        Automatically detect file format and read the file.
        
        This function detects the file extension and uses the appropriate reader.
        
        Args:
            file_path (str): Path to the file
            **kwargs: Additional options for the specific reader
            
        Returns:
            DataFrame: Spark DataFrame containing the data
            
        Raises:
            ValueError: If file format is not supported
            
        Example:
            >>> df = ingestor.read_auto("data/dataset.csv")
            >>> df = ingestor.read_auto("data/dataset.json")
        """
        # Get the file extension
        extension = get_file_extension(file_path).lower()
        
        logger.info(f"Auto-detecting format for {file_path}, detected: {extension}")
        
        # Route to appropriate reader based on extension
        if extension == 'csv':
            return self.read_csv(file_path, **kwargs)
        elif extension == 'json':
            return self.read_json(file_path, **kwargs)
        elif extension == 'parquet':
            return self.read_parquet(file_path)
        else:
            error_msg = f"Unsupported file format: {extension}. Supported: csv, json, parquet"
            logger.error(error_msg)
            raise ValueError(error_msg)
