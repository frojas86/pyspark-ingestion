"""
Main Example Script - CSV Data Ingestion
==========================================

This script demonstrates how to use the PySpark data ingestion framework
to read CSV files, perform transformations, and basic analysis.

Before running:
1. Install required packages: pip install -r requirements.txt
2. Ensure you have sample CSV data in the data/input directory
3. Update configuration in config/settings.yaml if needed
"""

# Import required modules
from pyspark.sql import SparkSession
from src.utils import get_or_create_spark_session
from src.data_ingestion import DataIngestor
from src.transformations import DataTransformer
from src.config_manager import ConfigManager
from src.logging_config import setup_logger

# Initialize logger for this script
logger = setup_logger(__name__)


def main():
    """
    Main function demonstrating CSV data ingestion and basic transformations.
    """
    try:
        # Step 1: Initialize Spark Session
        # ===================================
        # A SparkSession is the entry point to Spark functionality
        logger.info("Starting PySpark Data Ingestion Example")
        
        spark = get_or_create_spark_session(
            app_name="CSV-DataIngestion-Example",
            master="local[*]"  # Use all available cores
        )
        
        logger.info(f"Spark version: {spark.version}")
        
        # Step 2: Load Configuration
        # ============================
        # Configuration contains database credentials, file paths, etc.
        config = ConfigManager("config/settings.yaml")
        logger.info("Configuration loaded successfully")
        
        # Step 3: Initialize Data Ingestor
        # ==================================
        # DataIngestor handles reading from various sources
        ingestor = DataIngestor(spark)
        
        # Step 4: Read CSV File
        # ======================
        # Example CSV file path (you'll need to create this or use your own)
        csv_file = "data/input/sample_data.csv"
        
        logger.info(f"Reading CSV file: {csv_file}")
        
        # Read the CSV file with default settings
        # - header=True: first row contains column names
        # - infer_schema=True: automatically detect column types
        df = ingestor.read_csv(
            file_path=csv_file,
            header=True,
            delimiter=",",
            infer_schema=True
        )
        
        # Step 5: Display Data Information
        # ==================================
        print("\n" + "="*60)
        print("DATA OVERVIEW")
        print("="*60)
        
        # Show basic statistics
        DataTransformer.get_basic_statistics(df)
        
        # Step 6: Data Transformations
        # =============================
        print("\n" + "="*60)
        print("APPLYING TRANSFORMATIONS")
        print("="*60)
        
        # Example 1: Select specific columns
        # (Uncomment the relevant example for your data structure)
        """
        # If your CSV has columns: id, name, age, salary, department
        selected_columns = ["id", "name", "age", "salary"]
        df_selected = DataTransformer.select_columns(df, selected_columns)
        print("\nAfter selecting columns:")
        df_selected.show()
        """
        
        # Example 2: Filter rows (example filters are shown)
        """
        # Filter rows where age is greater than 25
        df_filtered = DataTransformer.filter_rows(df, "age > 25")
        print("\nAfter filtering (age > 25):")
        df_filtered.show()
        """
        
        # Example 3: Sort data by a column
        """
        # Sort by salary in descending order
        df_sorted = DataTransformer.sort(df, ["salary"], ascending=False)
        print("\nAfter sorting by salary (highest first):")
        df_sorted.show()
        """
        
        # Step 7: Save the processed data
        # ================================
        output_path = "data/output/processed_data.csv"
        logger.info(f"Saving processed data to: {output_path}")
        
        df.coalesce(1).write.csv(
            output_path,
            header=True,
            mode="overwrite"  # Overwrite if output already exists
        )
        
        logger.info("Data successfully written to output directory")
        
        print("\n" + "="*60)
        print("Processed data saved successfully!")
        print("Location:", output_path)
        print("="*60 + "\n")
        
    except Exception as e:
        logger.error(f"An error occurred: {str(e)}")
        raise
    finally:
        # Clean up: stop the Spark session
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    """
    Entry point for the script.
    This ensures the code only runs when the script is executed directly,
    not when it's imported as a module.
    """
    main()
