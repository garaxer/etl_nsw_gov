#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "psycopg2>=2.9.11",
#   "psycopg2-binary>=2.9.11",
#   "pyproj>=3.7.2",
#   "requests>=2.32.5",
#   "shapely>=2.1.2",
#   "click>=8.3.0",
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
Or with args: uv run main.py --target-crs EPSG:7844 --requested-crs EPSG:3857 --extract-batch-size 1000 --load-batch-size 1000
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
import click

# Geospatial libraries
from pyproj import Transformer
from shapely.geometry import Point, shape
from shapely.wkt import dumps as wkt_dumps
import shapely.errors
import psycopg2
from psycopg2.extras import execute_batch

# Configuration - would normally be imported from external file
CONFIG: Dict[str, Any] = {
    "SOURCE_URL": os.getenv(
        "SOURCE_URL",
        "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
    ),
    # Coordinate Reference Systems
    "REQUESTED_CRS": os.getenv(
        "REQUESTED_CRS", "EPSG:3857"
    ),  # Web Mercator (source system)
    "TARGET_CRS": os.getenv(
        "TARGET_CRS", "EPSG:7844"
    ),  # GDA2020 (target system as per requirements)
    # Database configuration
    "DB_HOST": os.getenv(
        "DB_HOST",
        "localhost",
    ),
    "DB_PORT": int(os.getenv("DB_PORT", "5432")),
    "DB_NAME": os.getenv("DB_NAME", "postgres"),
    "DB_USER": os.getenv("DB_USER", "postgres"),
    "DB_PASSWORD": os.getenv("DB_PASSWORD", "password"),
    # Processing configuration
    "EXTRACT_BATCH_SIZE": 2000,  # number of records requested per API call
    "LOAD_BATCH_SIZE": 40000,  # number of transformed rows inserted per DB batch
    "MAX_RETRIES": 3,
    "CHECKPOINT_INTERVAL": 10,
    "STREAMING_MODE": False,
    "USE_CONCURRENCY": True,
}

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class ETLError(Exception):
    """Custom exception for ETL-specific failures."""


class NSWGeospatialETL:
    """Complete ETL pipeline for NSW Features of Interest."""

    def __init__(self, config: Dict[str, Any]):
        """Initialize the ETL pipeline with configuration."""
        self.config = config
        self.db_config = {
            "host": config["DB_HOST"],
            "port": config["DB_PORT"],
            "database": config["DB_NAME"],
            "user": config["DB_USER"],
            "password": config["DB_PASSWORD"],
        }
        self.transformer = Transformer.from_crs(
            config["REQUESTED_CRS"], config["TARGET_CRS"], always_xy=True
        )
        self.session = self._build_session()
        self.source_crs = self._detect_source_crs()
        logger.info(
            "Initialized ETL: source %s -> target %s",
            self.source_crs,
            config["TARGET_CRS"],
        )

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=5,
            backoff_factor=1,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET", "POST"],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def _detect_source_crs(self) -> str:
        """Fetch layer metadata to detect the authoritative source CRS (wkid)."""
        try:
            response = self.session.get(
                self.config["SOURCE_URL"], params={"f": "json"}, timeout=30
            )
            response.raise_for_status()
            meta = response.json()
            sr = (
                meta.get("extent", {}).get("spatialReference")
                or meta.get("spatialReference")
                or {}
            )
            wkid = sr.get("latestWkid") or sr.get("wkid")
            if wkid:
                detected = f"EPSG:{wkid}"
                logger.info("Detected source CRS: %s", detected)
                return detected
        except (requests.RequestException, ValueError) as e:
            logger.warning("Could not auto-detect source CRS, falling back: %s", e)
        return self.config["REQUESTED_CRS"]

    # Schema
    def create_schema_sql(self) -> str:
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

    def create_schema(self) -> None:
        """Create the complete database schema matching the source exactly."""
        sql = self.create_schema_sql()
        try:
            with psycopg2.connect(**self.db_config) as conn, conn.cursor() as cur:
                cur.execute(sql)
            logger.info(
                "Schema created (target SRID=%s)",
                self.config["TARGET_CRS"].split(":")[1],
            )
        except (psycopg2.Error, ValueError) as e:
            logger.error("Failed to create database schema: %s", e)
            raise

    # Extraction
    def get_source_count(self) -> int:
        """Get the total count of features from the source."""
        try:
            r = self.session.get(
                f"{self.config['SOURCE_URL']}/query",
                params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
                timeout=30,
            )
            # e.g. https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&returnCountOnly=true&f=json
            r.raise_for_status()
            data = r.json()
            c = data.get("count", 0)
            logger.info("Source feature count: %s", c)
            return c
        except (requests.RequestException, ValueError) as e:
            raise ETLError("Failed to retrieve source count") from e

    def extract_batch(self, offset: int, size: int) -> List[Dict[str, Any]]:
        """Extract a batch of features from the source API."""
        params = {
            "where": "1=1",
            "outFields": "*",
            "outSR": self.config["REQUESTED_CRS"].split(":")[1],
            "returnGeometry": "true",
            "resultOffset": offset,
            "resultRecordCount": size,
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
                    raise ETLError(str(data["error"]))
                features = data.get("features", [])
                logger.info("Extracted %s features (offset %s)", len(features), offset)
                return features
            except (requests.RequestException, ValueError, ETLError) as e:
                if attempt == self.config["MAX_RETRIES"] - 1:
                    logger.error("Batch extraction failed after retries: %s", e)
                    raise
                logger.warning("Retry %s for offset %s: %s", attempt + 1, offset, e)
        return []

    def extract_all_concurrent(self, total: int) -> List[Dict[str, Any]]:
        """Extract features using concurrency for improved performance."""
        batch = self.config["EXTRACT_BATCH_SIZE"]
        offsets = list(range(0, total, batch))
        collected: List[Dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            fut_map = {
                pool.submit(self.extract_batch, off, batch): off for off in offsets
            }
            for fut in concurrent.futures.as_completed(fut_map):
                off = fut_map[fut]
                try:
                    collected.extend(fut.result())
                except Exception as e:
                    logger.error("Failed offset %s: %s", off, e)
        logger.info("Total features extracted: %s", len(collected))
        return collected

    def extract_features_sequential(self, total_features: int) -> List[Dict[str, Any]]:
        """Sequential extraction honoring server caps (fallback if concurrency disabled)."""
        batch_size = self.config["EXTRACT_BATCH_SIZE"]
        features: List[Dict[str, Any]] = []
        offset = 0
        while offset < total_features:
            batch = self.extract_batch(offset, batch_size)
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
            return self.extract_all_concurrent(total_features)
        return self.extract_features_sequential(total_features)

    # Transformation
    def _transform_geometry(self, geom: Dict[str, Any]) -> Optional[str]:
        """Transform ESRI geometry to PostGIS WKT in target CRS."""
        try:
            if not geom:
                return None
            if "x" in geom and "y" in geom:
                x, y = geom["x"], geom["y"]
                # Transform coordinates from source CRS to target CRS
                xt, yt = self.transformer.transform(x, y)
                return wkt_dumps(Point(xt, yt))
            # fallback shapely (rare for this layer is point-only)
            try:
                s = shape(geom)
                if s.geom_type == "Point":
                    xt, yt = self.transformer.transform(s.x, s.y)
                    return wkt_dumps(Point(xt, yt))
            except shapely.errors.GEOSException as ge:
                logger.warning("Shapely geometry failure: %s", ge)
        except (ValueError, TypeError) as e:
            logger.warning("Geometry transform error: %s", e)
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
                wkt_geometry = self._transform_geometry(geometry)
                if not wkt_geometry:
                    logger.warning(
                        "Skipping feature %s - invalid geometry", attrs.get("objectid")
                    )
                    continue

                # Prepare all attributes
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
                    self.source_crs,
                    self.config["TARGET_CRS"],
                    batch_id,
                )

                transformed_features.append(transformed_row)

            except (ValueError, TypeError) as e:
                logger.warning("Failed to transform feature: %s", e)
                continue

        logger.info(
            "Transformed %s features (batch %s)", len(transformed_features), batch_id
        )
        return transformed_features

    # Load
    def load_features_batch(self, rows: List[Tuple]) -> int:
        """Load a batch of transformed features into the database."""
        if not rows:
            return 0
        srid = int(self.config["TARGET_CRS"].split(":")[1])
        sql = """
        INSERT INTO nsw_features (
            objectid, topoid, createdate, objectmoddate, featuremoddate, classsubtype,
            featurereliabilitydate, attributereliabilitydate, capturesourcecode, capturemethodcode,
            planimetricaccuracy, verticalaccuracy, operationalstatus, generalnameoid, generalname,
            alternativelabel, buildingcomplextype, relevance, startdate, enddate, lastupdate, msoid,
            centroidid, shapeuuid, changetype, processstate, urbanity, original_geometry_wkt, geometry,
            source_url, ingestion_timestamp, original_crs, target_crs, extraction_batch_id
        ) VALUES (
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,ST_GeomFromText(%s,%s),%s,%s,%s,%s,%s
        )"""
        enhanced = [r[:29] + (srid,) + r[29:] for r in rows]
        try:
            with psycopg2.connect(**self.db_config) as conn, conn.cursor() as cur:
                execute_batch(cur, sql, enhanced, page_size=200)
            logger.info("Loaded %s features into database", len(rows))
            return len(rows)
        except psycopg2.Error as e:
            logger.error("Batch load failed: %s", e)
            raise

    # Validation helpers
    def validate_counts(self, source_total: int) -> None:
        """Validate feature counts between source and database."""
        try:
            with psycopg2.connect(**self.db_config) as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM nsw_features;")
                loaded = cur.fetchone()[0]
                logger.info(
                    "Validation - source: %s loaded: %s delta: %s",
                    source_total,
                    loaded,
                    source_total - loaded,
                )
        except psycopg2.Error as e:
            logger.error("Validation failed: %s", e)

    def log_null_geometry_percentage(self) -> None:
        """Log the percentage of features with NULL geometry."""
        try:
            with psycopg2.connect(**self.db_config) as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM nsw_features;")
                total = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM nsw_features WHERE geometry IS NULL;")
                nulls = cur.fetchone()[0]
                pct = (nulls / total * 100) if total else 0
                logger.info("NULL geometry rate: %.2f%% (%s/%s)", pct, nulls, total)
        except psycopg2.Error as e:
            logger.error("NULL geometry metric failed: %s", e)

    def log_validation_results(self, stats: Dict[str, int]) -> None:
        """Persist validation stats to JSON file (and optionally DB if table exists)."""
        try:
            with open("validation_report.json", "w", encoding="utf-8") as f:
                json.dump(stats, f, indent=2)
            logger.info("validation_report.json written")
        except OSError as e:
            logger.warning("Failed to write validation_report.json: %s", e)

    def run_streaming_etl_pipeline(self) -> Dict[str, int]:
        """Streaming mode: extract -> transform -> load per extraction batch."""
        logger.info("Running in STREAMING mode (per-batch ETL)")
        start_time = datetime.now()
        total_loaded = 0
        try:
            self.create_schema()
            total_features = self.get_source_count()
            extract_batch_size = self.config.get("EXTRACT_BATCH_SIZE", 1000)
            load_batch_size = self.config.get("LOAD_BATCH_SIZE", extract_batch_size)
            offset = 0
            batch_id = 1
            while offset < total_features:
                batch = self.extract_batch(offset, extract_batch_size)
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

    def run(self) -> Dict[str, int]:
        """Run the complete ETL pipeline."""
        if self.config.get("STREAMING_MODE"):
            return self.run_streaming_etl_pipeline()
        logger.info("Starting NSW Features of Interest ETL Pipeline (bulk mode)")
        start_time = datetime.now()
        # Setup database schema
        self.create_schema()

        # Get total count for validation
        source_total = self.get_source_count()

        # Extract features
        features = self.extract_all_features(source_total)

        # Determine effective batch size for transform/load loops
        load_batch = self.config["LOAD_BATCH_SIZE"]

        # Transform and load features
        loaded_total = 0
        for batch_id, i in enumerate(range(0, len(features), load_batch), start=1):
            transformed = self.transform_features_batch(
                features[i : i + load_batch], batch_id
            )
            loaded_total += self.load_features_batch(transformed)

        # Log NULL geometry percentage
        self.log_null_geometry_percentage()

        # Validate counts
        self.validate_counts(source_total)

        # Log completion
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()

        stats = {
            "start_time": start_time.isoformat(),
            "source_total": source_total,
            "loaded": loaded_total,
            "failed": source_total - loaded_total,
            "duration_sec": duration,
            "success_rate": round((loaded_total / source_total) * 100, 2),
        }

        self.log_validation_results(stats)
        return stats


@click.command()
@click.option(
    "--target-crs", default=None, help="Override target CRS (e.g., EPSG:7844)"
)
@click.option(
    "--requested-crs",
    default=None,
    help="Override requested/source CRS (e.g., EPSG:3857)",
)
@click.option(
    "--extract-batch-size", default=None, type=int, help="Batch size for API extraction"
)
@click.option(
    "--load-batch-size", default=None, type=int, help="Batch size for database inserts"
)
@click.option(
    "--stream",
    is_flag=True,
    help="Enable streaming mode (extract->transform->load per batch)",
)
def main(
    target_crs,
    requested_crs,
    extract_batch_size,
    load_batch_size,
    stream,
):
    """Main entry point for the ETL pipeline."""
    cfg = CONFIG.copy()
    if target_crs:
        cfg["TARGET_CRS"] = target_crs
    if requested_crs:
        cfg["REQUESTED_CRS"] = requested_crs
    if extract_batch_size:
        cfg["EXTRACT_BATCH_SIZE"] = extract_batch_size
    if load_batch_size:
        cfg["LOAD_BATCH_SIZE"] = load_batch_size
    if stream:
        cfg["STREAMING_MODE"] = True
    try:
        etl = NSWGeospatialETL(cfg)
        results = etl.run()

        logger.info("=== ETL PIPELINE COMPLETED ===")
        logger.info("ETL results: %s", results)
    except Exception as e:
        logger.error("ETL failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
