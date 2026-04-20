"""
PySpark Data Ingestion Framework - Setup File
==============================================

This file configures how the package is built and distributed.
Standard setup file for Python packages.
"""

from setuptools import setup, find_packages

# Read the README file for the long description
with open("docs/README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    # Package metadata
    name="pyspark-data-ingestion",
    version="1.0.0",
    author="Your Name",
    author_email="your.email@example.com",
    description="A comprehensive PySpark framework for data ingestion from multiple sources",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/pyspark-data-ingestion",
    
    # Package contents
    packages=find_packages(),
    
    # Python version requirement
    python_requires=">=3.7",
    
    # Core dependencies
    install_requires=[
        "pyspark>=3.0.0,<4.0.0",
        "pyyaml>=5.4.0",
    ],
    
    # Optional dependencies (install with: pip install pyspark-data-ingestion[database])
    extras_require={
        "database": [
            "psycopg2-binary>=2.8.0",
            "mysql-connector-python>=8.0.0",
            "pyodbc>=4.0.0",
        ],
        "cloud": [
            "s3fs>=0.4.0",
            "google-cloud-storage>=1.40.0",
            "azure-storage-blob>=12.0.0",
        ],
        "dev": [
            "pytest>=6.0.0",
            "pytest-cov>=2.10.0",
            "flake8>=3.9.0",
            "black>=21.0",
        ],
        "all": [
            "psycopg2-binary>=2.8.0",
            "mysql-connector-python>=8.0.0",
            "pyodbc>=4.0.0",
            "s3fs>=0.4.0",
            "google-cloud-storage>=1.40.0",
            "azure-storage-blob>=12.0.0",
            "pytest>=6.0.0",
            "pytest-cov>=2.10.0",
        ],
    },
    
    # Package classifiers (used by PyPI)
    classifiers=[
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.7",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Development Status :: 4 - Beta",
        "Environment :: Console",
        "Intended Audience :: Developers",
        "Intended Audience :: Data Scientists",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Topic :: Scientific/Engineering :: Information Analysis",
    ],
    
    # Keywords for package discovery
    keywords="pyspark data-ingestion etl big-data distributed-computing",
    
    # Project URLs
    project_urls={
        "Documentation": "https://github.com/yourusername/pyspark-data-ingestion/wiki",
        "Source": "https://github.com/yourusername/pyspark-data-ingestion",
        "Tracker": "https://github.com/yourusername/pyspark-data-ingestion/issues",
    },
)
