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

Prerequisites: populate environment variable DB_PASSWORD with the database password.

Usage: uv run main.py
"""

import json
import logging
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
import requests
import concurrent.futures
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter
import os
import argparse

# Geospatial libraries
from pyproj import Transformer
from shapely.geometry import Point, shape
from shapely.wkt import dumps as wkt_dumps
import shapely.errors
import psycopg2
from psycopg2.extras import execute_batch

# Configuration - would normally be imported from external file
CONFIG = {
    # Source configuration
    "SOURCE_URL": "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
    # Coordinate Reference Systems
    "REQUESTED_CRS": "EPSG:3857",  # Web Mercator (source system)
    "TARGET_CRS": "EPSG:7844",  # GDA2020 (target system as per requirements)
    # Database configuration
    "DB_HOST": os.getenv(
        "DB_PASSWORD",
        "localhost",
    ),
    "DB_PORT": 5432,
    "DB_NAME": "postgres",
    "DB_USER": "postgres",
    "DB_PASSWORD": os.getenv("DB_PASSWORD", "password"),
    # Processing configuration
    "EXTRACT_BATCH_SIZE": 1000,  # number of records requested per API call
    "LOAD_BATCH_SIZE": 5000,  # number of transformed rows inserted per DB batch
    "MAX_RETRIES": 3,
    "CHECKPOINT_INTERVAL": 10,
    "STREAMING_MODE": False,
    "USE_CONCURRENCY": False,
}

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class ETLError(Exception):
    """Custom exception for ETL-specific failures."""

    pass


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

        # Initialize session with retry
        self.session = self._create_retry_session()

        self.detected_source_crs = self.get_source_spatial_reference()
        logger.info("Using detected source CRS: %s", self.detected_source_crs)

        logger.info("Initialized NSW Geospatial ETL Pipeline")
        logger.info(
            "Source CRS: %s -> Target CRS: %s",
            config["REQUESTED_CRS"],
            config["TARGET_CRS"],
        )

    def _create_retry_session(self) -> requests.Session:
        """Create a requests.Session with Retry for network resilience."""
        session = requests.Session()
        retries = Retry(
            total=5,
            backoff_factor=1,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET", "POST"],
        )
        adapter = HTTPAdapter(max_retries=retries)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def get_source_spatial_reference(self) -> str:
        """Fetch layer metadata to detect the authoritative source CRS (wkid)."""
        try:
            resp = self.session.get(
                self.config["SOURCE_URL"], params={"f": "json"}, timeout=30
            )
            resp.raise_for_status()
            meta = resp.json()
            sr = (
                meta.get("extent", {}).get("spatialReference")
                or meta.get("spatialReference")
                or {}
            )
            wkid = sr.get("latestWkid") or sr.get("wkid")
            if wkid:
                detected = f"EPSG:{wkid}"
                logger.info("Detected source spatial reference: %s", detected)
                return detected
        except (requests.RequestException, ValueError) as e:
            logger.warning(
                "Could not detect source spatial reference, using configured REQUESTED_CRS: %s",
                e,
            )
        return self.config["REQUESTED_CRS"]

    def validate_counts(self, source_count: int) -> None:
        """Validate feature counts between source and database."""
        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM nsw_features;")
                    loaded_count = cur.fetchone()[0]

                    logger.info(
                        "Source count: %s, Loaded count: %s", source_count, loaded_count
                    )

                    if source_count != loaded_count:
                        logger.warning(
                            "Discrepancy detected: %s features missing",
                            source_count - loaded_count,
                        )

        except (psycopg2.Error, ValueError) as e:
            logger.error("Validation failed: %s", e)

    def log_null_geometry_percentage(self) -> None:
        """Log the percentage of features with NULL geometry."""
        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM nsw_features;")
                    total_count = cur.fetchone()[0]

                    cur.execute(
                        "SELECT COUNT(*) FROM nsw_features WHERE geometry IS NULL;"
                    )
                    null_count = cur.fetchone()[0]

                    percentage = (
                        (null_count / total_count) * 100 if total_count > 0 else 0
                    )
                    logger.info(
                        "Percentage of features with NULL geometry: %.2f%%", percentage
                    )
        except (psycopg2.Error, ValueError) as e:
            logger.error("Failed to log NULL geometry percentage: %s", e)

    def extract_features_concurrently(
        self, total_features: int
    ) -> List[Dict[str, Any]]:
        """Extract features using concurrency for improved performance."""
        batch_size = self.config["EXTRACT_BATCH_SIZE"]
        offsets = range(0, total_features, batch_size)

        features = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            future_to_offset = {
                executor.submit(self.extract_features_batch, offset, batch_size): offset
                for offset in offsets
            }
            for future in concurrent.futures.as_completed(future_to_offset):
                offset = future_to_offset[future]
                try:
                    batch_features = future.result()
                    features.extend(batch_features)
                except (requests.RequestException, ValueError) as e:
                    logger.error("Failed to extract batch at offset %s: %s", offset, e)

        return features

    def create_database_schema(self) -> None:
        """Create the complete database schema matching the source exactly."""
        schema_sql = self.create_database_schema_sql()

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    cur.execute(schema_sql)
                    logger.info(
                        "Created database schema successfully with SRID %s",
                        self.config["TARGET_CRS"].split(":")[1],
                    )
        except (psycopg2.Error, ValueError) as e:
            logger.error("Failed to create database schema: %s", e)
            raise

    def create_database_schema_sql(self) -> str:
        """Generate the SQL for creating the database schema."""
        target_srid = int(self.config["TARGET_CRS"].split(":")[1])
        return f"""
        DROP TABLE IF EXISTS nsw_features CASCADE;
        CREATE TABLE nsw_features (
            id SERIAL PRIMARY KEY,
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
            original_geometry_wkt TEXT,
            geometry GEOMETRY(POINT, {target_srid}),
            source_url TEXT,
            ingestion_timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            original_crs TEXT,
            target_crs TEXT,
            extraction_batch_id INTEGER
        );
        CREATE INDEX idx_nsw_features_objectid ON nsw_features (objectid);
        CREATE INDEX idx_nsw_features_geometry ON nsw_features USING GIST (geometry);
        CREATE INDEX idx_nsw_features_generalname ON nsw_features (generalname);
        CREATE INDEX idx_nsw_features_ingestion ON nsw_features (ingestion_timestamp);
        """

    def export_schema_to_file(self, file_path: str = "schema.sql") -> None:
        """Export the database schema to a file."""
        try:
            schema_sql = self.create_database_schema_sql()
            with open(file_path, "w", encoding="utf-8") as schema_file:
                schema_file.write(schema_sql)
            logger.info("Database schema exported to %s", file_path)
        except OSError as e:
            logger.error("Failed to export schema to file: %s", e)

    def get_total_feature_count(self) -> int:
        """Get the total count of features from the source."""
        params = {"where": "1=1", "returnCountOnly": "true", "f": "json"}
        # e.g. https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&returnCountOnly=true&f=json
        try:
            response = self.session.get(
                f"{self.config['SOURCE_URL']}/query", params=params, timeout=30
            )
            response.raise_for_status()
            data = response.json()
            count = data.get("count", 0)
            logger.info("Total features in source: %s", count)
            return count
        except (requests.RequestException, ValueError) as e:
            logger.error("Failed to get feature count: %s", e)
            raise ETLError("Feature count retrieval failed") from e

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
                response = self.session.get(
                    f"{self.config['SOURCE_URL']}/query", params=params, timeout=60
                )
                response.raise_for_status()
                data = response.json()

                if "error" in data:
                    raise ETLError(f"API Error: {data['error']}")

                features = data.get("features", [])
                logger.info("Extracted %s features (offset: %s)", len(features), offset)
                return features

            except (requests.RequestException, ValueError, ETLError) as e:
                if attempt == self.config["MAX_RETRIES"] - 1:
                    logger.error(
                        "Failed to extract batch after %s attempts: %s",
                        self.config["MAX_RETRIES"],
                        e,
                    )
                    raise
                logger.warning("Attempt %s failed, retrying: %s", attempt + 1, e)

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

            except shapely.errors.GEOSException as shape_error:
                logger.warning("Shapely geometry processing failed: %s", shape_error)
                return None

        except (ValueError, TypeError) as e:
            logger.warning("Geometry transformation failed: %s", e)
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

                # Capture original geometry WKT (point assumption) BEFORE transform
                original_wkt = None
                if geometry and "x" in geometry and "y" in geometry:
                    try:
                        original_wkt = wkt_dumps(Point(geometry["x"], geometry["y"]))
                    except (ValueError, TypeError):  # narrowed exception scope
                        original_wkt = None

                # Transform geometry
                wkt_geometry = self.transform_geometry(geometry)
                if not wkt_geometry:
                    logger.warning(
                        "Skipping feature %s - invalid geometry", attrs.get("objectid")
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
                    original_wkt,  # new field
                    wkt_geometry,  # transformed geometry
                    self.config["SOURCE_URL"],
                    current_timestamp,
                    self.detected_source_crs,
                    self.config["TARGET_CRS"],
                    batch_id,
                )

                transformed_features.append(transformed_row)

            except (ValueError, TypeError) as e:
                logger.warning("Failed to transform feature: %s", e)
                continue

        logger.info(
            "Transformed %s features in batch %s", len(transformed_features), batch_id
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
            processstate, urbanity, original_geometry_wkt, geometry, source_url, ingestion_timestamp,
            original_crs, target_crs, extraction_batch_id
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            ST_GeomFromText(%s, %s), %s, %s, %s, %s, %s
        )
        """

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    # Modify each feature tuple to include target_srid as a parameter
                    enhanced_features = []
                    for feature in features:
                        # feature structure indices (1-based doc):
                        # 28 = original_geometry_wkt, 29 = geometry_wkt, then metadata
                        # Need geometry_wkt THEN srid for ST_GeomFromText(geom_wkt, srid)
                        # So insert srid AFTER geometry_wkt (index 29, 0-based slice 0:29)
                        enhanced_feature = feature[:29] + (target_srid,) + feature[29:]
                        enhanced_features.append(enhanced_feature)

                    execute_batch(cur, insert_sql, enhanced_features, page_size=100)
                    logger.info("Loaded %s features into database", len(features))
                    return len(features)
        except (psycopg2.Error, ValueError) as e:
            logger.error("Failed to load batch: %s", e)
            if features:
                logger.error("Feature tuple length: %s", len(features[0]))
            logger.error("Expected parameters: 34")
            raise

    def log_validation_results(self, stats: Dict[str, int]) -> None:
        """Persist validation stats to JSON file (and optionally DB if table exists)."""
        report = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "source_total": stats.get("source_total"),
            "loaded": stats.get("loaded"),
            "failed": stats.get("failed"),
            "success_rate": round(
                (stats.get("loaded", 0) / stats.get("source_total", 1)) * 100, 2
            ),
        }
        try:
            with open("validation_report.json", "w", encoding="utf-8") as f:
                json.dump(report, f, indent=2)
            logger.info("validation_report.json written")
        except OSError as e:
            logger.warning("Failed to write validation_report.json: %s", e)

    def extract_features_sequential(self, total_features: int) -> List[Dict[str, Any]]:
        """Sequential extraction honoring server caps (fallback if concurrency disabled)."""
        batch_size = self.config["EXTRACT_BATCH_SIZE"]
        features: List[Dict[str, Any]] = []
        offset = 0
        while offset < total_features:
            batch = self.extract_features_batch(offset, batch_size)
            if not batch:
                logger.info(
                    "No more features returned before reaching advertised count; stopping early."
                )
                break
            features.extend(batch)
            returned = len(batch)
            offset += returned
            if returned < batch_size:
                logger.info(
                    "Server returned fewer than requested (likely last page or cap reached); stopping loop."
                )
                break
        logger.info(
            "Sequential extraction gathered %s features (expected %s)",
            len(features),
            total_features,
        )
        return features

    def extract_all_features(self, total_features: int) -> List[Dict[str, Any]]:
        """Decide extraction strategy based on configuration."""
        batch_size = self.config["EXTRACT_BATCH_SIZE"]
        logger.info(
            "Using batch size %s (concurrency=%s)",
            batch_size,
            "ON" if self.config["USE_CONCURRENCY"] else "OFF",
        )
        if self.config["USE_CONCURRENCY"]:
            return self.extract_features_concurrently(total_features)
        return self.extract_features_sequential(total_features)

    def run_streaming_etl_pipeline(self) -> Dict[str, int]:
        """Streaming mode: extract -> transform -> load per extraction batch."""
        logger.info("Running in STREAMING mode (per-batch ETL)")
        start_time = datetime.now()
        total_loaded = 0
        try:
            self.create_database_schema()
            total_features = self.get_total_feature_count()
            extract_batch_size = self.config.get("EXTRACT_BATCH_SIZE", 1000)
            load_batch_size = self.config.get("LOAD_BATCH_SIZE", extract_batch_size)
            offset = 0
            batch_id = 1
            while offset < total_features:
                batch = self.extract_features_batch(offset, extract_batch_size)
                if not batch:
                    logger.info("No features returned at offset %s; stopping.", offset)
                    break
                transformed = self.transform_features_batch(batch, batch_id)
                # Further subdivide into load batches if different
                for i in range(0, len(transformed), load_batch_size):
                    slice_batch = transformed[i : i + load_batch_size]
                    loaded = self.load_features_batch(slice_batch)
                    total_loaded += loaded
                logger.info(
                    "Progress: %s/%s (%.2f%%)",
                    total_loaded,
                    total_features,
                    (total_loaded / total_features * 100) if total_features else 0.0,
                )
                if len(batch) < extract_batch_size:
                    logger.info(
                        "Last page detected (returned %s < %s)",
                        len(batch),
                        extract_batch_size,
                    )
                    break
                offset += extract_batch_size
                batch_id += 1
            self.log_null_geometry_percentage()
            self.validate_counts(total_features)
            stats = {
                "source_total": total_features,
                "loaded": total_loaded,
                "failed": total_features - total_loaded,
            }
            self.log_validation_results(stats)
            duration = (datetime.now() - start_time).total_seconds()
            logger.info("Streaming ETL completed in %.2f seconds", duration)
            return stats
        except (ETLError, psycopg2.Error, requests.RequestException, ValueError) as e:
            logger.error("Streaming ETL failed: %s", e)
            raise

    def run_etl_pipeline(self) -> Dict[str, int]:
        """Run the complete ETL pipeline."""
        if self.config.get("STREAMING_MODE"):
            return self.run_streaming_etl_pipeline()
        logger.info("Starting NSW Features of Interest ETL Pipeline (bulk mode)")
        start_time = datetime.now()

        try:
            # Setup database schema
            self.create_database_schema()

            # Get total count for validation
            total_features = self.get_total_feature_count()

            # Extract features
            raw_features = self.extract_all_features(total_features)

            # Determine effective batch size for transform/load loops
            load_batch_size = self.config.get(
                "LOAD_BATCH_SIZE", self.config.get("EXTRACT_BATCH_SIZE", 1000)
            )
            logger.info("Load batch size: %s", load_batch_size)

            # Transform and load features
            total_loaded = 0
            for batch_id, i in enumerate(
                range(0, len(raw_features), load_batch_size), start=1
            ):
                batch_features = raw_features[i : i + load_batch_size]
                transformed_features = self.transform_features_batch(
                    batch_features, batch_id
                )
                total_loaded += self.load_features_batch(transformed_features)

            # Log NULL geometry percentage
            self.log_null_geometry_percentage()

            # Validate counts
            self.validate_counts(total_features)

            # Log completion
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()

            stats = {
                "source_total": total_features,
                "loaded": total_loaded,
                "failed": total_features - total_loaded,
            }

            self.log_validation_results(stats)

            logger.info("ETL Pipeline (bulk) completed in %.2f seconds", duration)
            logger.info("Total features loaded: %s", total_loaded)

            return stats

        except (ETLError, psycopg2.Error, ValueError, requests.RequestException) as e:
            logger.error("ETL Pipeline failed: %s", e)
            raise


def parse_args():
    parser = argparse.ArgumentParser(description="NSW Features of Interest ETL")
    parser.add_argument(
        "--target-crs",
        dest="target_crs",
        default=None,
        help="Override target CRS e.g. EPSG:7844",
    )
    parser.add_argument(
        "--requested-crs",
        dest="requested_crs",
        default=None,
        help="Override requested/source CRS e.g. EPSG:3857",
    )
    parser.add_argument(
        "--use-concurrency",
        dest="use_concurrency",
        action="store_true",
        help="Enable concurrent extraction",
    )
    # Removed legacy --batch-size argument (redundant)
    parser.add_argument(
        "--stream",
        dest="stream",
        action="store_true",
        help="Enable streaming mode (extract->transform->load per batch)",
    )
    parser.add_argument(
        "--extract-batch-size",
        dest="extract_batch_size",
        type=int,
        default=None,
        help="Batch size for API extraction",
    )
    parser.add_argument(
        "--load-batch-size",
        dest="load_batch_size",
        type=int,
        default=None,
        help="Batch size for DB inserts",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    runtime_config = CONFIG.copy()
    if args.target_crs:
        runtime_config["TARGET_CRS"] = args.target_crs
    if args.requested_crs:
        runtime_config["REQUESTED_CRS"] = args.requested_crs
    # Removed legacy args.batch_size handling
    if args.extract_batch_size:
        runtime_config["EXTRACT_BATCH_SIZE"] = args.extract_batch_size
    if args.load_batch_size:
        runtime_config["LOAD_BATCH_SIZE"] = args.load_batch_size
    if args.stream:
        runtime_config["STREAMING_MODE"] = True
    if args.use_concurrency:
        runtime_config["USE_CONCURRENCY"] = True
    # Ensure any stale BATCH_SIZE key is removed
    runtime_config.pop("BATCH_SIZE", None)
    try:
        # Initialize and run ETL
        etl = NSWGeospatialETL(runtime_config)
        etl.export_schema_to_file("schema.sql")
        results = etl.run_etl_pipeline()

        # Log final results
        logger.info("=== ETL PIPELINE COMPLETED ===")
        logger.info("Source features: %s", results["source_total"])
        logger.info("Loaded features: %s", results["loaded"])
        logger.info("Failed features: %s", results["failed"])

        if results["loaded"] > 0:
            success_rate = (results["loaded"] / results["source_total"]) * 100
            logger.info("Success rate: %.2f%%", success_rate)

    except (ETLError, psycopg2.Error, ValueError, requests.RequestException) as e:
        logger.error("ETL job failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
