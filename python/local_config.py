"""
Local configuration for NSW Geospatial ETL development environment

This file contains configuration settings for running the ETL job locally
during development and testing.
"""

import os
from typing import Dict, Any

# Local development configuration
LOCAL_CONFIG = {
    # PostgreSQL/PostGIS connection for local development
    "database": {
        "host": os.getenv("PG_HOST", "localhost"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "database": os.getenv("PG_DATABASE", "nsw_geospatial"),
        "username": os.getenv("PG_USERNAME", "postgres"),
        "password": os.getenv("PG_PASSWORD", "password"),
    },
    # NSW Features of Interest API configuration
    "api": {
        "source_url": "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
        "timeout": 60,
        "max_retries": 3,
        "retry_delay": 1.0,
    },
    # Coordinate Reference System configuration
    "crs": {
        "requested_crs": "EPSG:3857",  # Web Mercator (source system)
        "target_crs": "EPSG:7844",  # GDA2020 (target system as per requirements)
    },
    # Data processing configuration
    "processing": {
        "batch_size": 1000,
        "stream_batch_size": 500,
        "checkpoint_interval": 10,
        "max_records": None,  # None for unlimited
    },
    # Logging configuration
    "logging": {
        "level": "INFO",
        "format": "%(asctime)s - %(levelname)s - %(message)s",
        "file": "logs/nsw_geospatial_etl.log",
    },
    # Spark configuration for local development
    "spark": {
        "app_name": "NSW-Geospatial-ETL-Local",
        "master": "local[*]",
        "configs": {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        },
    },
}


def get_etl_config() -> Dict[str, Any]:
    """Get complete ETL configuration for the NSW Geospatial pipeline"""
    return {
        # Source configuration
        "SOURCE_URL": LOCAL_CONFIG["api"]["source_url"],
        # CRS configuration
        "REQUESTED_CRS": LOCAL_CONFIG["crs"]["requested_crs"],
        "TARGET_CRS": LOCAL_CONFIG["crs"]["target_crs"],
        # Database configuration
        "DB_HOST": LOCAL_CONFIG["database"]["host"],
        "DB_PORT": LOCAL_CONFIG["database"]["port"],
        "DB_NAME": LOCAL_CONFIG["database"]["database"],
        "DB_USER": LOCAL_CONFIG["database"]["username"],
        "DB_PASSWORD": LOCAL_CONFIG["database"]["password"],
        # Processing configuration
        "BATCH_SIZE": LOCAL_CONFIG["processing"]["batch_size"],
        "STREAM_BATCH_SIZE": LOCAL_CONFIG["processing"]["stream_batch_size"],
        "CHECKPOINT_INTERVAL": LOCAL_CONFIG["processing"]["checkpoint_interval"],
        "MAX_RETRIES": LOCAL_CONFIG["api"]["max_retries"],
    }
