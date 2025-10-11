#!/usr/bin/env python3
"""Glue-compatible ETL entrypoint (simplified).
- Mirrors main.py core ETL (bulk load) without CLI argument parsing, streaming mode toggles, or concurrency flags.
- Always uses concurrent extraction for performance.
- When executed inside AWS Glue, initializes Glue context / job and reads job parameters.
"""
from __future__ import annotations

import sys, os, logging, json
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
import concurrent.futures
import requests
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter

import psycopg2
from psycopg2.extras import execute_batch
from pyproj import Transformer
from shapely.geometry import Point, shape
from shapely.wkt import dumps as wkt_dumps
import shapely.errors

# Detect Glue environment
IS_GLUE_ENV = "awsglue" in sys.modules or any("glue" in arg.lower() for arg in sys.argv)
if IS_GLUE_ENV:
    try:
        from awsglue.utils import getResolvedOptions
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from pyspark.context import SparkContext
    except ImportError as e:
        print(f"Warning: Failed to import Glue libraries: {e}")
        IS_GLUE_ENV = False

# Base configuration (can be overridden by Glue job params or env vars).
CONFIG: Dict[str, Any] = {
    "SOURCE_URL": os.getenv(
        "SOURCE_URL",
        "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
    ),
    "REQUESTED_CRS": os.getenv("REQUESTED_CRS", "EPSG:3857"),
    "TARGET_CRS": os.getenv("TARGET_CRS", "EPSG:7844"),
    "DB_HOST": os.getenv("DB_HOST", "localhost"),
    "DB_PORT": int(os.getenv("DB_PORT", "5432")),
    "DB_NAME": os.getenv("DB_NAME", "postgres"),
    "DB_USER": os.getenv("DB_USER", "postgres"),
    "DB_PASSWORD": os.getenv("DB_PASSWORD", "password"),
    "EXTRACT_BATCH_SIZE": int(os.getenv("EXTRACT_BATCH_SIZE", "1000")),
    "LOAD_BATCH_SIZE": int(os.getenv("LOAD_BATCH_SIZE", "1000")),
    "MAX_RETRIES": int(os.getenv("MAX_RETRIES", "3")),
}

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("glue_etl")


class ETLError(Exception):
    """Custom ETL exception for controlled failure escalation."""


class NSWGeospatialETL:
    """Complete ETL pipeline for NSW Features of Interest."""

    def __init__(self, config: Dict[str, Any]):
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
        srid = int(self.config["TARGET_CRS"].split(":")[1])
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
            geometry GEOMETRY(POINT, {srid}),
            source_url TEXT,
            ingestion_timestamp TIMESTAMPTZ DEFAULT NOW(),
            original_crs TEXT,
            target_crs TEXT,
            extraction_batch_id INTEGER
        );
        CREATE INDEX idx_nsw_features_objectid ON nsw_features(objectid);
        CREATE INDEX idx_nsw_features_geom ON nsw_features USING GIST(geometry);
        CREATE INDEX idx_nsw_features_ingest ON nsw_features(ingestion_timestamp);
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

    # Pipeline
    def run(self) -> Dict[str, int]:
        """Run the complete ETL pipeline."""
        logger.info("Starting NSW Features of Interest ETL Pipeline (bulk mode)")
        start_time = datetime.now()
        # Setup database schema
        self.create_schema()

        # Get total count for validation
        source_total = self.get_source_count()

        # Extract features
        features = self.extract_all_concurrent(source_total)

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
            "source_total": source_total,
            "loaded": loaded_total,
            "failed": source_total - loaded_total,
            "duration_sec": duration,
            "success_rate": round((loaded_total / source_total) * 100, 2),
        }

        self.log_validation_results(stats)
        return stats


# Glue configuration helper


def get_glue_configuration() -> Dict[str, Any]:
    required = ["JOB_NAME"]
    optional = [
        "DB_HOST",
        "DB_NAME",
        "DB_USER",
        "DB_PASSWORD",
        "SOURCE_URL",
        "REQUESTED_CRS",
        "TARGET_CRS",
        "EXTRACT_BATCH_SIZE",
        "LOAD_BATCH_SIZE",
    ]
    args = getResolvedOptions(sys.argv, required)
    for p in optional:
        try:
            args.update(getResolvedOptions(sys.argv, [p]))
        except Exception:
            pass
    cfg = CONFIG.copy()
    for k in optional:
        if k in args:
            if k in {"EXTRACT_BATCH_SIZE", "LOAD_BATCH_SIZE"}:
                cfg[k] = int(args[k])
            else:
                cfg[k] = args[k]
    return cfg, args


# Entrypoint


def main():  # noqa: D401
    if IS_GLUE_ENV:
        logger.info("=== RUNNING IN AWS GLUE ENVIRONMENT ===")
        sc = SparkContext()
        glue_context = GlueContext(sc)
        spark = (
            glue_context.spark_session
        )  # noqa: F841 (spark may be used for future extensions)
        config, args = get_glue_configuration()
        job = Job(glue_context)
        job.init(args["JOB_NAME"], args)
        etl = NSWGeospatialETL(config)
        results = etl.run()
        logger.info("Glue ETL results: %s", results)
        job.commit()
    else:
        logger.info("=== RUNNING IN LOCAL ENVIRONMENT ===")
        etl = NSWGeospatialETL(CONFIG)
        try:
            results = etl.run()
            logger.info("Local ETL results: %s", results)
        except Exception as e:
            logger.error("Local ETL failed: %s", e)
            sys.exit(1)


if __name__ == "__main__":
    main()
