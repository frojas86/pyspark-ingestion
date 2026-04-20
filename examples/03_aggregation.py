"""
Example: Data Aggregation and Grouping
========================================

This script demonstrates how to aggregate and group data,
which is useful for creating summaries and reports.

Common use cases:
- Calculate total sales by region
- Find average salary by department
- Count customers by status
"""

from pyspark.sql import SparkSession
from src.utils import get_or_create_spark_session
from src.data_ingestion import DataIngestor
from src.transformations import DataTransformer
from src.logging_config import setup_logger

logger = setup_logger(__name__)


def main():
    """
    Demonstrate data aggregation and grouping operations.
    """
    try:
        logger.info("Starting data aggregation example")
        
        # Initialize Spark Session
        spark = get_or_create_spark_session(
            app_name="Aggregation-Example",
            master="local[*]"
        )
        
        # Initialize Data Ingestor
        ingestor = DataIngestor(spark)
        
        print("\n" + "="*60)
        print("DATA AGGREGATION AND GROUPING EXAMPLE")
        print("="*60)
        
        # Read sample data
        try:
            # Assuming we have a CSV with employee data
            # (id, name, department, salary)
            df = ingestor.read_csv("data/input/employees.csv")
            
            print("\nOriginal data:")
            df.show(10)
            
            # Example 1: Simple grouping - count employees by department
            # ===========================================================
            logger.info("Grouping employees by department")
            df_dept_count = DataTransformer.group_and_aggregate(
                df,
                group_by_columns=["department"],
                agg_operations={"id": "count"}
            )
            
            # Rename the count column for clarity
            df_dept_count = df_dept_count.withColumnRenamed("count(id)", "employee_count")
            
            print("\nEmployee count by department:")
            df_dept_count.show()
            
            # Example 2: Multiple aggregations
            # ==================================
            logger.info("Computing multiple statistics by department")
            df_dept_stats = DataTransformer.group_and_aggregate(
                df,
                group_by_columns=["department"],
                agg_operations={
                    "salary": "avg",      # Average salary
                    "id": "count"         # Count of employees
                }
            )
            
            print("\nDepartment statistics (avg salary and employee count):")
            df_dept_stats.show()
            
            # Example 3: Sort aggregated results
            # ====================================
            logger.info("Sorting departments by employee count")
            df_sorted = DataTransformer.sort(
                df_dept_count,
                columns=["employee_count"],
                ascending=False  # Highest count first
            )
            
            print("\nDepartments sorted by employee count (highest first):")
            df_sorted.show()
            
            # Save aggregated results
            output_path = "data/output/department_stats.csv"
            logger.info(f"Saving aggregation results to: {output_path}")
            df_dept_stats.coalesce(1).write.csv(output_path, header=True, mode="overwrite")
            
        except FileNotFoundError as e:
            logger.warning(f"Sample file not found: {e}")
            logger.info("To run this example, create a CSV file at: data/input/employees.csv")
            logger.info("CSV should have columns: id, name, department, salary")
        
        print("\n" + "="*60)
        print("Aggregation example completed!")
        print("="*60 + "\n")
        
    except Exception as e:
        logger.error(f"Error in aggregation example: {str(e)}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
