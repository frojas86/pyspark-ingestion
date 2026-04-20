"""
Logging Configuration Module
=============================

This module sets up consistent logging across the entire PySpark application.
Logging helps you track what your code is doing, debug issues, and monitor data flows.
"""

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path


def setup_logger(name: str, log_file: str = "logs/pyspark_app.log") -> logging.Logger:
    """
    Configure and return a logger instance with both console and file handlers.
    
    This function sets up a logger that:
    - Writes to console (for immediate feedback)
    - Writes to a file (for historical records)
    - Automatically rotates log files when they get too large
    
    Args:
        name (str): Name of the logger (typically the module's __name__)
        log_file (str): Path to the log file
        
    Returns:
        logging.Logger: Configured logger instance
        
    Example:
        >>> logger = setup_logger(__name__)
        >>> logger.info("Application started")
        >>> logger.error("An error occurred!")
    """
    # Create logs directory if it doesn't exist
    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Create logger instance
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    
    # Define log message format
    # Format includes: timestamp, logger name, log level, and the message
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Console Handler: prints logs to console
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)
    
    # File Handler: writes logs to file with rotation
    # RotatingFileHandler automatically creates new log files when the current one exceeds maxBytes
    file_handler = RotatingFileHandler(
        log_file,
        maxBytes=10 * 1024 * 1024,  # 10 MB
        backupCount=5  # Keep 5 backup log files
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    
    # Add handlers to logger if they don't already exist
    # (prevents duplicate log messages)
    if not logger.handlers:
        logger.addHandler(console_handler)
        logger.addHandler(file_handler)
    
    return logger
