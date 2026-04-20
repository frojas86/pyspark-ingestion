"""
Data Transformation Module
==========================

This module provides utility functions for common data transformations on Spark DataFrames.
Transformations are operations that modify your data (filtering, aggregation, joining, etc.)
"""

from typing import List, Optional
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, desc, asc, count, sum as spark_sum, avg, min as spark_min, max as spark_max,
    year, month, dayofmonth
)
from src.logging_config import setup_logger

# Initialize logger for this module
logger = setup_logger(__name__)


class DataTransformer:
    """
    Utility class for common data transformation operations on Spark DataFrames.
    """
    
    @staticmethod
    def select_columns(df: DataFrame, columns: List[str]) -> DataFrame:
        """
        Select specific columns from a DataFrame.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            columns (List[str]): List of column names to keep
            
        Returns:
            DataFrame: DataFrame with only the selected columns
            
        Example:
            >>> df_subset = DataTransformer.select_columns(df, ["id", "name", "email"])
        """
        logger.info(f"Selecting columns: {columns}")
        return df.select(columns)
    
    @staticmethod
    def filter_rows(df: DataFrame, condition: str) -> DataFrame:
        """
        Filter rows based on a SQL condition.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            condition (str): Filter condition as a string (e.g., "age > 18")
            
        Returns:
            DataFrame: Filtered DataFrame
            
        Example:
            >>> adult_users = DataTransformer.filter_rows(df, "age >= 18")
            >>> active_users = DataTransformer.filter_rows(df, "status = 'active'")
        """
        logger.info(f"Applying filter: {condition}")
        return df.filter(condition)
    
    @staticmethod
    def rename_columns(df: DataFrame, rename_map: dict) -> DataFrame:
        """
        Rename columns in a DataFrame.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            rename_map (dict): Dictionary mapping old column names to new names
            
        Returns:
            DataFrame: DataFrame with renamed columns
            
        Example:
            >>> df = DataTransformer.rename_columns(
            ...     df,
            ...     {"old_name": "new_name", "id": "customer_id"}
            ... )
        """
        logger.info(f"Renaming columns: {rename_map}")
        result_df = df
        for old_name, new_name in rename_map.items():
            result_df = result_df.withColumnRenamed(old_name, new_name)
        return result_df
    
    @staticmethod
    def drop_duplicates(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
        """
        Remove duplicate rows from a DataFrame.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            subset (Optional[List[str]]): Columns to consider for uniqueness.
                                         If None, considers all columns
            
        Returns:
            DataFrame: DataFrame with duplicates removed
            
        Example:
            >>> df_unique = DataTransformer.drop_duplicates(df)
            >>> df_unique = DataTransformer.drop_duplicates(df, subset=["email"])
        """
        logger.info("Removing duplicate rows")
        return df.dropDuplicates(subset=subset)
    
    @staticmethod
    def group_and_aggregate(
        df: DataFrame,
        group_by_columns: List[str],
        agg_operations: dict
    ) -> DataFrame:
        """
        Group data and perform aggregation operations.
        
        Aggregation is combining multiple rows into summary statistics.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            group_by_columns (List[str]): Columns to group by
            agg_operations (dict): Dictionary of column_name -> aggregation_function
                                  Example: {"salary": "avg", "age": "max", "count": "count"}
            
        Returns:
            DataFrame: Aggregated DataFrame
            
        Example:
            >>> # Calculate average salary and max age by department
            >>> result = DataTransformer.group_and_aggregate(
            ...     df,
            ...     group_by_columns=["department"],
            ...     agg_operations={"salary": "avg", "age": "max"}
            ... )
        """
        logger.info(f"Grouping by {group_by_columns} and applying aggregations")
        
        grouped = df.groupBy(group_by_columns)
        
        # Build aggregation expressions
        agg_expressions = {}
        for col_name, agg_func in agg_operations.items():
            if agg_func == "count":
                agg_expressions[col_name] = count(col_name)
            elif agg_func == "sum":
                agg_expressions[col_name] = spark_sum(col_name)
            elif agg_func == "avg":
                agg_expressions[col_name] = avg(col_name)
            elif agg_func == "min":
                agg_expressions[col_name] = spark_min(col_name)
            elif agg_func == "max":
                agg_expressions[col_name] = spark_max(col_name)
        
        return grouped.agg(agg_expressions)
    
    @staticmethod
    def sort(
        df: DataFrame,
        columns: List[str],
        ascending: bool = True
    ) -> DataFrame:
        """
        Sort DataFrame by one or more columns.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            columns (List[str]): Column names to sort by
            ascending (bool): Sort direction (default: True for ascending)
            
        Returns:
            DataFrame: Sorted DataFrame
            
        Example:
            >>> df_sorted = DataTransformer.sort(df, ["salary"], ascending=False)
            >>> df_sorted = DataTransformer.sort(df, ["department", "salary"])
        """
        logger.info(f"Sorting by columns: {columns}, ascending: {ascending}")
        
        order_columns = [
            asc(col_name) if ascending else desc(col_name)
            for col_name in columns
        ]
        return df.orderBy(order_columns)
    
    @staticmethod
    def join_dataframes(
        left_df: DataFrame,
        right_df: DataFrame,
        on: List[str],
        how: str = "inner"
    ) -> DataFrame:
        """
        Join two DataFrames together.
        
        Joining combines data from two tables based on matching values.
        
        Args:
            left_df (DataFrame): Left DataFrame
            right_df (DataFrame): Right DataFrame
            on (List[str]): Column names to join on (must exist in both DataFrames)
            how (str): Type of join - "inner", "left", "right", "outer" (default: "inner")
            
        Returns:
            DataFrame: Joined DataFrame
            
        Example:
            >>> # Inner join: only rows that exist in both tables
            >>> df_customers = spark.read.csv("customers.csv", header=True)
            >>> df_orders = spark.read.csv("orders.csv", header=True)
            >>> df_result = DataTransformer.join_dataframes(
            ...     df_customers,
            ...     df_orders,
            ...     on=["customer_id"],
            ...     how="inner"
            ... )
        """
        logger.info(f"Joining DataFrames on {on} with {how.upper()} join")
        return left_df.join(right_df, on=on, how=how)
    
    @staticmethod
    def get_basic_statistics(df: DataFrame) -> None:
        """
        Display basic statistics about a DataFrame.
        
        Args:
            df (DataFrame): Input Spark DataFrame
            
        Example:
            >>> DataTransformer.get_basic_statistics(df)
        """
        logger.info("Computing basic statistics")
        print(f"\n{'='*50}")
        print(f"DataFrame Statistics")
        print(f"{'='*50}")
        print(f"Number of rows: {df.count()}")
        print(f"Number of columns: {len(df.columns)}")
        print(f"\nColumn names and types:")
        df.printSchema()
        print(f"\nFirst few rows:")
        df.show(5)
        print(f"\nBasic numerical statistics:")
        df.describe().show()
