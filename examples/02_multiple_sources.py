"""
Example: Multiple Data Sources
===============================

This script demonstrates how to read from multiple data sources
(CSV, JSON, Parquet, Database) and combine them.

This is useful when you need to integrate data from different systems.
"""

from pyspark.sql import SparkSession
from src.utils import get_or_create_spark_session
from src.data_ingestion import DataIngestor
from src.transformations import DataTransformer
from src.config_manager import ConfigManager
from src.logging_config import setup_logger

logger = setup_logger(__name__)


def main():
    """
    Demonstrate reading from multiple sources and joining data.
    """
    try:
        logger.info("Starting multiple data sources example")
        
        # Initialize Spark Session
        spark = get_or_create_spark_session(
            app_name="Multiple-Sources-Example",
            master="local[*]"
        )
        
        # Load configuration
        config = ConfigManager("config/settings.yaml")
        
        # Initialize Data Ingestor
        ingestor = DataIngestor(spark)
        
        print("\n" + "="*60)
        print("READING DATA FROM MULTIPLE SOURCES")
        print("="*60)
        
        # Example 1: Read CSV file
        # =========================
        logger.info("Reading CSV data...")
        try:
            df_csv = ingestor.read_csv("data/input/customers.csv")
            print("\nCustomers (from CSV):")
            df_csv.show(5)
        except FileNotFoundError:
            logger.warning("CSV file not found - skipping this example")
            df_csv = None
        
        # Example 2: Read JSON file
        # ==========================
        logger.info("Reading JSON data...")
        try:
            df_json = ingestor.read_json("data/input/orders.json")
            print("\nOrders (from JSON):")
            df_json.show(5)
        except FileNotFoundError:
            logger.warning("JSON file not found - skipping this example")
            df_json = None
        
        # Example 3: Read Parquet file
        # ==============================
        logger.info("Reading Parquet data...")
        try:
            df_parquet = ingestor.read_parquet("data/input/transactions.parquet")
            print("\nTransactions (from Parquet):")
            df_parquet.show(5)
        except FileNotFoundError:
            logger.warning("Parquet file not found - skipping this example")
            df_parquet = None
        
        # Example 4: Join data from multiple sources
        # ===========================================
        if df_csv is not None and df_json is not None:
            logger.info("Joining customer and order data")
            print("\n" + "="*60)
            print("JOINING DATA")
            print("="*60)
            
            # Join customers with orders
            # This assumes both DataFrames have a 'customer_id' or 'id' column
            df_joined = DataTransformer.join_dataframes(
                left_df=df_csv,
                right_df=df_json,
                on=["customer_id"],  # Adjust column name as needed
                how="inner"  # Only include matching records
            )
            
            print("\nJoined data (customers + orders):")
            df_joined.show(5)
            
            # Save joined data
            output_path = "data/output/joined_data.parquet"
            logger.info(f"Saving joined data to: {output_path}")
            df_joined.write.parquet(output_path, mode="overwrite")
        
        print("\n" + "="*60)
        print("Example completed successfully!")
        print("="*60 + "\n")
        
    except Exception as e:
        logger.error(f"Error in multiple sources example: {str(e)}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
