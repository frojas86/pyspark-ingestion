"""
Configuration Manager Module
=============================

This module handles all configuration settings for the PySpark application.
Configuration management allows you to control application behavior without changing code.
"""

import yaml
import json
from pathlib import Path
from typing import Dict, Any, Optional


class ConfigManager:
    """
    Manages configuration settings for the PySpark application.
    
    Supports loading configuration from YAML and JSON files.
    Example config structure:
        database:
          host: localhost
          port: 5432
          username: user
          password: pass
    """
    
    def __init__(self, config_file: Optional[str] = None):
        """
        Initialize the ConfigManager.
        
        Args:
            config_file (Optional[str]): Path to the configuration file (YAML or JSON).
                                         If None, creates empty configuration.
        """
        self.config: Dict[str, Any] = {}
        
        # Load configuration from file if provided
        if config_file:
            self.load_config(config_file)
    
    def load_config(self, config_file: str) -> None:
        """
        Load configuration from a YAML or JSON file.
        
        Args:
            config_file (str): Path to the configuration file
            
        Raises:
            FileNotFoundError: If the configuration file doesn't exist
            ValueError: If the file format is not supported
            
        Example:
            >>> config_manager = ConfigManager()
            >>> config_manager.load_config("config/settings.yaml")
        """
        config_path = Path(config_file)
        
        # Check if file exists
        if not config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_file}")
        
        # Load based on file extension
        file_extension = config_path.suffix.lower()
        
        if file_extension == '.yaml' or file_extension == '.yml':
            with open(config_path, 'r') as f:
                self.config = yaml.safe_load(f) or {}
        elif file_extension == '.json':
            with open(config_path, 'r') as f:
                self.config = json.load(f)
        else:
            raise ValueError(f"Unsupported config file format: {file_extension}")
    
    def get(self, key: str, default_value: Any = None) -> Any:
        """
        Retrieve a configuration value using dot notation for nested keys.
        
        Args:
            key (str): Configuration key. Use dots for nested access (e.g., "database.host")
            default_value (Any): Value to return if key doesn't exist
            
        Returns:
            Any: Configuration value or default value
            
        Example:
            >>> host = config_manager.get("database.host", "localhost")
            >>> port = config_manager.get("database.port", 5432)
        """
        # Split the key by dots for nested access
        keys = key.split('.')
        value = self.config
        
        # Navigate through nested dictionary
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default_value
        
        return value
    
    def set(self, key: str, value: Any) -> None:
        """
        Set a configuration value using dot notation for nested keys.
        
        Args:
            key (str): Configuration key. Use dots for nested access.
            value (Any): Value to set
            
        Example:
            >>> config_manager.set("database.host", "192.168.1.1")
        """
        # Split the key by dots for nested access
        keys = key.split('.')
        config = self.config
        
        # Navigate to the correct nested dictionary, creating dicts as needed
        for k in keys[:-1]:
            if k not in config:
                config[k] = {}
            config = config[k]
        
        # Set the final value
        config[keys[-1]] = value
    
    def get_all(self) -> Dict[str, Any]:
        """
        Get all configuration values.
        
        Returns:
            Dict[str, Any]: Complete configuration dictionary
        """
        return self.config.copy()
