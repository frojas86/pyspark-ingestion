"""
Example: Database Connection
=============================

This script demonstrates how to read data from and write data to databases.
Before running this example, you'll need:
1. A database server running (PostgreSQL, MySQL, SQL Server, etc.)
2. JDBC driver for your database in the classpath
3. Updated database credentials in config/settings.yaml
"""

from pyspark.sql import SparkSession
from src.utils import get_or_create_spark_session
from src.data_ingestion import DataIngestor
from src.config_manager import ConfigManager
from src.logging_config import setup_logger

logger = setup_logger(__name__)


def main():
    """
    Demonstrate database connectivity.
    """
    try:
        logger.info("Starting database connection example")
        
        # Load configuration
        config = ConfigManager("config/settings.yaml")
        
        # Initialize Spark Session with additional configs for database driver
        # (You may need to add JDBC driver JARs to classpath)
        spark = get_or_create_spark_session(
            app_name="Database-Example",
            master="local[*]",
            configs={
                # Additional Spark configs can be specified here
                # "spark.jars": "/path/to/postgresql-driver.jar"
            }
        )
        
        # Initialize Data Ingestor
        ingestor = DataIngestor(spark)
        
        print("\n" + "="*60)
        print("DATABASE CONNECTION EXAMPLE")
        print("="*60)
        
        # Example: Read from PostgreSQL database
        # ========================================
        logger.info("Reading from PostgreSQL database")
        
        # Get database configuration
        db_config = config.get("database.postgresql", {})
        
        if not db_config:
            logger.warning("PostgreSQL configuration not found in settings.yaml")
            print("\nTo use this example:")
            print("1. Install PostgreSQL driver: pip install psycopg2")
            print("2. Update config/settings.yaml with your database credentials")
            print("3. Ensure your database is running and accessible")
            return
        
        # Prepare JDBC connection properties
        properties = {
            "user": db_config.get("user", ""),
            "password": db_config.get("password", ""),
            "driver": db_config.get("driver", "org.postgresql.Driver")
        }
        
        # Note: This is a demonstration. The actual database read requires:
        # 1. A running PostgreSQL instance
        # 2. The PostgreSQL JDBC driver in Spark's classpath
        # 3. Valid credentials and database setup
        
        try:
            # Read from a table in the database
            df = ingestor.read_from_jdbc(
                url=db_config.get("url", ""),
                table="customers",  # Replace with your actual table name
                properties=properties
            )
            
            print("\nData from database:")
            df.show(10)
            
            # Example: Write DataFrame back to database
            # ===========================================
            # This writes the processed data to a new table
            logger.info("Writing data to database table: processed_customers")
            
            df.write.jdbc(
                url=db_config.get("url", ""),
                table="processed_customers",
                mode="overwrite",  # Options: "overwrite", "append", "ignore", "error"
                properties=properties
            )
            
            logger.info("Data successfully written to database")
            
        except Exception as e:
            logger.error(f"Database connection error: {str(e)}")
            logger.info("Make sure:")
            print("  - Database server is running")
            print("  - Credentials in config/settings.yaml are correct")
            print("  - JDBC driver is installed and in classpath")
            print("  - Table names exist and are accessible")
        
        print("\n" + "="*60)
        print("Database example completed!")
        print("="*60 + "\n")
        
    except Exception as e:
        logger.error(f"Error in database example: {str(e)}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
