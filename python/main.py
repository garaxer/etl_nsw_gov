#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "psycopg2>=2.9.10",
#   "pyproj>=3.7.2",
#   "requests>=2.32.5",
#   "shapely>=2.1.2",
# ]
# ///
"""
NSW Features of Interest ETL Pipeline

Complete ETL pipeline that extracts geospatial data from NSW ESRI Feature Service,
transforms it, and loads it into PostgreSQL/PostGIS database.

Features:
- Efficient batch processing
- Complete field extraction from source
- Coordinate system transformation
- Data validation and logging

Author: Gary Bagnall

Usage: uv run main.py
"""

import json
import logging
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
import requests

# Geospatial libraries
from pyproj import Transformer
from shapely.geometry import Point, shape
from shapely.wkt import dumps as wkt_dumps
import psycopg2
from psycopg2.extras import execute_batch

# Configuration
CONFIG = {
    # Source configuration
    "SOURCE_URL": "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
    # Coordinate Reference Systems
    "REQUESTED_CRS": "EPSG:3857",  # Web Mercator (source system)
    "TARGET_CRS": "EPSG:7844",  # GDA2020 (target system as per requirements)
    # Database configuration (will be overridden by job parameters)
    "DB_HOST": "localhost",
    "DB_PORT": 5432,
    "DB_NAME": "nsw_geospatial",
    "DB_USER": "postgres",
    "DB_PASSWORD": "password",
    # Processing configuration
    "BATCH_SIZE": 1000,
    "MAX_RETRIES": 3,
    # Processing configuration
    "CHECKPOINT_INTERVAL": 10,
}

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class NSWGeospatialETL:
    """Complete ETL pipeline for NSW Features of Interest."""

    def __init__(self, config: Dict[str, Any]):
        """Initialize the ETL pipeline with configuration."""
        self.config = config

        # Initialize coordinate transformer
        self.transformer = Transformer.from_crs(
            config["REQUESTED_CRS"], config["TARGET_CRS"], always_xy=True
        )

        # Database configuration
        self.db_config = {
            "host": config["DB_HOST"],
            "port": config["DB_PORT"],
            "database": config["DB_NAME"],
            "user": config["DB_USER"],
            "password": config["DB_PASSWORD"],
        }

        logger.info("Initialized NSW Geospatial ETL Pipeline")
        logger.info(
            f"Source CRS: {config['REQUESTED_CRS']} -> Target CRS: {config['TARGET_CRS']}"
        )

    def create_database_schema(self) -> None:
        """Create the complete database schema matching the source exactly."""
        schema_sql = self.create_database_schema_sql()

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    cur.execute(schema_sql)
                    logger.info(
                        f"Created database schema successfully with SRID {self.config['TARGET_CRS'].split(':')[1]}"
                    )
        except Exception as e:
            logger.error(f"Failed to create database schema: {e}")
            raise

    def create_database_schema_sql(self) -> str:
        """Generate the SQL for creating the database schema."""
        target_srid = int(self.config["TARGET_CRS"].split(":")[1])
        return f"""
        -- Drop existing table if exists
        DROP TABLE IF EXISTS nsw_features CASCADE;
        
        -- Create main table with all fields from the source
        CREATE TABLE nsw_features (
            id SERIAL PRIMARY KEY,
            
            -- Original attributes (matching source schema exactly!!)
            objectid INTEGER,
            topoid BIGINT,
            createdate BIGINT,
            objectmoddate BIGINT,
            featuremoddate BIGINT,
            classsubtype INTEGER,
            featurereliabilitydate BIGINT,
            attributereliabilitydate BIGINT,
            capturesourcecode INTEGER,
            capturemethodcode INTEGER,
            planimetricaccuracy DOUBLE PRECISION,
            verticalaccuracy DOUBLE PRECISION,
            operationalstatus INTEGER,
            generalnameoid INTEGER,
            generalname TEXT,
            alternativelabel TEXT,
            buildingcomplextype INTEGER,
            relevance INTEGER,
            startdate BIGINT,
            enddate BIGINT,
            lastupdate BIGINT,
            msoid INTEGER,
            centroidid INTEGER,
            shapeuuid TEXT,
            changetype VARCHAR(10),
            processstate TEXT,
            urbanity VARCHAR(10),
            
            -- Geometry (transformed to target CRS)
            geometry GEOMETRY(POINT, {target_srid}),
            
            -- Metadata fields
            source_url TEXT,
            ingestion_timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            original_crs TEXT,
            target_crs TEXT,
            
            -- Additional metadata
            extraction_batch_id INTEGER,
        );
        
        -- Create indexes for performance
        CREATE INDEX idx_nsw_features_objectid ON nsw_features (objectid);
        CREATE INDEX idx_nsw_features_generalname ON nsw_features (generalname);
        CREATE INDEX idx_nsw_features_urbanity ON nsw_features (urbanity);
        CREATE INDEX idx_nsw_features_ingestion ON nsw_features (ingestion_timestamp);
        
        -- Spatial index for geometry queries
        CREATE INDEX idx_nsw_features_geometry ON nsw_features USING GIST (geometry);
        
        -- Create validation table for tracking
        CREATE TABLE IF NOT EXISTS etl_validation_log (
            id SERIAL PRIMARY KEY,
            run_timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            source_count INTEGER,
            loaded_count INTEGER,
            failed_count INTEGER,
            validation_status VARCHAR(20),
            notes TEXT
        );
        """

    def export_schema_to_file(self, file_path: str = "schema.sql") -> None:
        """Export the database schema to a file."""
        try:
            schema_sql = self.create_database_schema_sql()
            with open(file_path, "w") as schema_file:
                schema_file.write(schema_sql)
            logger.info(f"Database schema exported to {file_path}")
        except Exception as e:
            logger.error(f"Failed to export schema to file: {e}")

    def get_total_feature_count(self) -> int:
        """Get the total count of features from the source."""
        params = {"where": "1=1", "returnCountOnly": "true", "f": "json"}

        try:
            response = requests.get(
                f"{self.config['SOURCE_URL']}/query", params=params, timeout=30
            )
            response.raise_for_status()
            data = response.json()
            count = data.get("count", 0)
            logger.info(f"Total features in source: {count}")
            return count
        except Exception as e:
            logger.error(f"Failed to get feature count: {e}")
            raise

    def extract_features_batch(
        self, offset: int, batch_size: int
    ) -> List[Dict[str, Any]]:
        """Extract a batch of features from the source API."""
        params = {
            "where": "1=1",
            "outFields": "*",  # Extract all fields as required
            "outSR": self.config["REQUESTED_CRS"].split(":")[1],  # Use requested CRS
            "returnGeometry": "true",
            "resultOffset": offset,
            "resultRecordCount": batch_size,
            "f": "json",
        }

        for attempt in range(self.config["MAX_RETRIES"]):
            try:
                response = requests.get(
                    f"{self.config['SOURCE_URL']}/query", params=params, timeout=60
                )
                response.raise_for_status()
                data = response.json()

                if "error" in data:
                    raise Exception(f"API Error: {data['error']}")

                features = data.get("features", [])
                logger.info(f"Extracted {len(features)} features (offset: {offset})")
                return features

            except Exception as e:
                if attempt == self.config["MAX_RETRIES"] - 1:
                    logger.error(
                        f"Failed to extract batch after {self.config['MAX_RETRIES']} attempts: {e}"
                    )
                    raise
                logger.warning(f"Attempt {attempt + 1} failed, retrying: {e}")

    def transform_geometry(self, esri_geometry: Dict[str, Any]) -> Optional[str]:
        """Transform ESRI geometry to PostGIS WKT in target CRS."""
        try:
            if not esri_geometry:
                return None

            # Handle point geometry (most common in this dataset)
            if "x" in esri_geometry and "y" in esri_geometry:
                x, y = esri_geometry["x"], esri_geometry["y"]

                # Transform coordinates from source CRS to target CRS
                x_transformed, y_transformed = self.transformer.transform(x, y)
                point = Point(x_transformed, y_transformed)
                return wkt_dumps(point)

            # Handle other geometry types using shapely
            try:
                geom = shape(esri_geometry)
                if geom.geom_type == "Point":
                    x_transformed, y_transformed = self.transformer.transform(
                        geom.x, geom.y
                    )
                    transformed_geom = Point(x_transformed, y_transformed)
                else:
                    # For complex geometries, transform all coordinates
                    coords = list(geom.coords)
                    transformed_coords = [
                        self.transformer.transform(x, y) for x, y in coords
                    ]
                    transformed_geom = type(geom)(transformed_coords)

                return wkt_dumps(transformed_geom)

            except Exception as shape_error:
                logger.warning(f"Shapely geometry processing failed: {shape_error}")
                return None

        except Exception as e:
            logger.warning(f"Geometry transformation failed: {e}")
            return None

    def transform_features_batch(
        self, features: List[Dict[str, Any]], batch_id: int
    ) -> List[Tuple]:
        """Transform a batch of features to database format."""
        transformed_features = []
        current_timestamp = datetime.now()

        for feature in features:
            try:
                attrs = feature.get("attributes", {})
                geometry = feature.get("geometry")

                # Transform geometry
                wkt_geometry = self.transform_geometry(geometry)
                if not wkt_geometry:
                    logger.warning(
                        f"Skipping feature {attrs.get('objectid')} - invalid geometry"
                    )
                    continue

                # Prepare all attributes (handle None values appropriately)
                transformed_row = (
                    # Original attributes
                    attrs.get("objectid"),
                    attrs.get("topoid"),
                    attrs.get("createdate"),
                    attrs.get("objectmoddate"),
                    attrs.get("featuremoddate"),
                    attrs.get("classsubtype"),
                    attrs.get("featurereliabilitydate"),
                    attrs.get("attributereliabilitydate"),
                    attrs.get("capturesourcecode"),
                    attrs.get("capturemethodcode"),
                    attrs.get("planimetricaccuracy"),
                    attrs.get("verticalaccuracy"),
                    attrs.get("operationalstatus"),
                    attrs.get("generalnameoid"),
                    attrs.get("generalname"),
                    attrs.get("alternativelabel"),
                    attrs.get("buildingcomplextype"),
                    attrs.get("relevance"),
                    attrs.get("startdate"),
                    attrs.get("enddate"),
                    attrs.get("lastupdate"),
                    attrs.get("msoid"),
                    attrs.get("centroidid"),
                    attrs.get("shapeuuid"),
                    attrs.get("changetype"),
                    attrs.get("processstate"),
                    attrs.get("urbanity"),
                    # Geometry
                    wkt_geometry,
                    # Metadata
                    self.config["SOURCE_URL"],
                    current_timestamp,
                    self.config["REQUESTED_CRS"],
                    self.config["TARGET_CRS"],
                    batch_id,
                )

                transformed_features.append(transformed_row)

            except Exception as e:
                logger.warning(f"Failed to transform feature: {e}")
                continue

        logger.info(
            f"Transformed {len(transformed_features)} features in batch {batch_id}"
        )
        return transformed_features

    def load_features_batch(self, features: List[Tuple]) -> int:
        """Load a batch of transformed features into the database."""
        if not features:
            return 0

        # Extract SRID from TARGET_CRS (e.g., "EPSG:7844" -> 7844)
        target_srid = int(self.config["TARGET_CRS"].split(":")[1])

        # Use proper parameterized query - include ALL fields including processing_status
        insert_sql = """
        INSERT INTO nsw_features (
            objectid, topoid, createdate, objectmoddate, featuremoddate,
            classsubtype, featurereliabilitydate, attributereliabilitydate,
            capturesourcecode, capturemethodcode, planimetricaccuracy,
            verticalaccuracy, operationalstatus, generalnameoid, generalname,
            alternativelabel, buildingcomplextype, relevance, startdate,
            enddate, lastupdate, msoid, centroidid, shapeuuid, changetype,
            processstate, urbanity, geometry, source_url, ingestion_timestamp,
            original_crs, target_crs, extraction_batch_id
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            ST_GeomFromText(%s, %s), %s, %s, %s, %s, %s
        )
        """

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    # Modify each feature tuple to include target_srid as a parameter
                    enhanced_features = []
                    for feature in features:
                        # Insert target_srid as parameter after geometry (position 27)
                        # feature[27] is the geometry WKT, we add target_srid after it
                        enhanced_feature = feature[:28] + (target_srid,) + feature[28:]
                        enhanced_features.append(enhanced_feature)

                    execute_batch(cur, insert_sql, enhanced_features, page_size=100)
                    return len(features)
        except Exception as e:
            logger.error(f"Failed to load batch: {e}")
            logger.error(
                f"Feature tuple length: {len(features[0]) if features else 'No features'}"
            )
            logger.error(
                f"Expected parameters: 34"
            )  # 27 attrs + geometry + srid + 6 metadata fields
            raise

    def stream_process_features(self) -> Dict[str, int]:
        """Process features using streaming approach with extract-transform-load per batch."""
        logger.info("Starting streaming ETL process")

        # Get total count for validation
        total_features = self.get_total_feature_count()

        # Initialize counters
        offset = 0
        batch_id = 1
        total_loaded = 0
        total_failed = 0

        # Process in streaming fashion
        while offset < total_features:
            try:
                logger.info(f"Processing batch {batch_id} (offset: {offset})")

                # Extract
                features = self.extract_features_batch(
                    offset, self.config["BATCH_SIZE"]
                )
                if not features:
                    break

                # Transform
                transformed_features = self.transform_features_batch(features, batch_id)

                # Load
                loaded_count = self.load_features_batch(transformed_features)
                total_loaded += loaded_count

                failed_in_batch = len(features) - loaded_count
                total_failed += failed_in_batch

                logger.info(
                    f"Batch {batch_id} complete: {loaded_count} loaded, "
                    f"{failed_in_batch} failed. Total progress: {offset + len(features)}/{total_features}"
                )

                # Move to next batch
                offset += self.config["BATCH_SIZE"]
                batch_id += 1

                # Checkpoint logging every N batches
                if batch_id % self.config["CHECKPOINT_INTERVAL"] == 0:
                    logger.info(f"Checkpoint: {total_loaded} features loaded so far")

            except Exception as e:
                logger.error(f"Batch {batch_id} failed: {e}")
                total_failed += self.config["BATCH_SIZE"]
                offset += self.config["BATCH_SIZE"]
                batch_id += 1
                continue

        # Log validation results
        results = {
            "source_total": total_features,
            "loaded": total_loaded,
            "failed": total_failed,
        }

        self.log_validation_results(results)
        return results

    def log_validation_results(self, results: Dict[str, int]) -> None:
        """Log validation results to the database and save to a JSON file."""
        validation_status = "SUCCESS" if results["failed"] == 0 else "PARTIAL_SUCCESS"
        if results["loaded"] == 0:
            validation_status = "FAILED"

        notes = f"Loaded {results['loaded']}/{results['source_total']} features"
        if results["failed"] > 0:
            notes += f". {results['failed']} features failed to load."

        insert_sql = """
        INSERT INTO etl_validation_log (source_count, loaded_count, failed_count, validation_status, notes)
        VALUES (%s, %s, %s, %s, %s)
        """

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        insert_sql,
                        (
                            results["source_total"],
                            results["loaded"],
                            results["failed"],
                            validation_status,
                            notes,
                        ),
                    )
            logger.info(f"Validation results logged: {validation_status}")
        except Exception as e:
            logger.error(f"Failed to log validation results: {e}")

        # Save validation results to JSON file
        try:
            with open("validation_report.json", "w") as json_file:
                json.dump(results, json_file, indent=4)
            logger.info("Validation report saved to validation_report.json")
        except Exception as e:
            logger.error(f"Failed to save validation report: {e}")

    def run_etl_pipeline(self) -> Dict[str, int]:
        """Run the complete ETL pipeline."""
        logger.info("Starting NSW Features of Interest ETL Pipeline")
        start_time = datetime.now()

        try:
            # Setup database schema
            self.create_database_schema()

            # Run streaming ETL process
            results = self.stream_process_features()

            # Log completion
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()

            logger.info(f"ETL Pipeline completed in {duration:.2f} seconds")
            logger.info(f"Results: {results}")

            # Validation check
            if results["loaded"] != results["source_total"]:
                logger.warning(
                    f"Data validation warning: {results['source_total'] - results['loaded']} features missing"
                )
            else:
                logger.info("Data validation successful: All features loaded")

            return results

        except Exception as e:
            logger.error(f"ETL Pipeline failed: {e}")
            raise


def main():
    """Main entry point for the ETL job."""
    try:
        # Initialize and run ETL
        etl = NSWGeospatialETL(CONFIG)
        etl.export_schema_to_file("schema.sql")
        results = etl.run_etl_pipeline()

        # Log final results
        logger.info("=== ETL PIPELINE COMPLETED ===")
        logger.info(f"Source features: {results['source_total']}")
        logger.info(f"Loaded features: {results['loaded']}")
        logger.info(f"Failed features: {results['failed']}")

        if results["loaded"] > 0:
            success_rate = (results["loaded"] / results["source_total"]) * 100
            logger.info(f"Success rate: {success_rate:.2f}%")

    except Exception as e:
        logger.error(f"ETL job failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
