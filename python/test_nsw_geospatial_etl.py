#!/usr/bin/env python3
"""NSW Geospatial ETL Test Suite"""

import subprocess
import sys
from datetime import datetime
from unittest.mock import Mock, patch
import pytest
import psycopg2
import requests

try:
    from main import NSWGeospatialETL, ETLError
except ImportError:
    from main import NSWGeospatialETL  # fallback

    ETLError = Exception

TEST_CONFIG = {
    "SOURCE_URL": "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3",
    "REQUESTED_CRS": "EPSG:3857",
    "TARGET_CRS": "EPSG:7844",
    "DB_HOST": "localhost",
    "DB_PORT": 5432,
    "DB_NAME": "test_nsw_geospatial",
    "DB_USER": "postgres",
    "DB_PASSWORD": "password",
    "EXTRACT_BATCH_SIZE": 10,
    "LOAD_BATCH_SIZE": 5,
    "MAX_RETRIES": 2,
    "CHECKPOINT_INTERVAL": 2,
    "STREAMING_MODE": False,
    "USE_CONCURRENCY": False,
}

SAMPLE_FEATURES = [
    {
        "attributes": {
            "objectid": 653,
            "topoid": 500195058,
            "generalname": "ST MARIA GORETTI CHURCH",
            "urbanity": "S",
        },
        "geometry": {"x": 15812247.4433, "y": -4041116.6042},
    },
    {
        "attributes": {
            "objectid": 654,
            "topoid": 500195059,
            "generalname": "SYDNEY HARBOUR BRIDGE",
            "urbanity": "U",
        },
        "geometry": {"x": 15811000.0000, "y": -4040000.0000},
    },
]


class TestNSWGeospatialETL:
    @pytest.fixture
    def etl(self):
        return NSWGeospatialETL(TEST_CONFIG)

    def test_init(self, etl):
        assert etl.transformer is not None
        assert etl.config["TARGET_CRS"] == TEST_CONFIG["TARGET_CRS"]

    @patch("main.requests.Session.get")
    def test_get_count_success(self, mock_get, etl):
        mock_resp = Mock()
        mock_resp.json.return_value = {"count": 12345}
        mock_resp.raise_for_status = Mock()
        mock_get.return_value = mock_resp
        assert etl.get_source_count() == 12345

    @patch("main.requests.Session.get")
    def test_get_count_failure(self, mock_get, etl):
        mock_get.side_effect = requests.RequestException("API Error")
        with pytest.raises(ETLError):
            etl.get_source_count()

    @patch("main.requests.Session.get")
    def test_extract_batch(self, mock_get, etl):
        mock_resp = Mock()
        mock_resp.json.return_value = {"features": SAMPLE_FEATURES}
        mock_resp.raise_for_status = Mock()
        mock_get.return_value = mock_resp
        features = etl.extract_batch(0, 10)
        assert len(features) == 2
        assert features[0]["attributes"]["objectid"] == 653

    def test_transform_geometry(self, etl):
        wkt = etl._transform_geometry({"x": 15812247.4433, "y": -4041116.6042})
        assert wkt is not None and wkt.startswith("POINT")

    def test_transform_geometry_invalid(self, etl):
        assert etl._transform_geometry(None) is None
        assert etl._transform_geometry({}) is None

    @patch("main.psycopg2.connect")
    def test_create_schema(self, mock_connect, etl):
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_conn.__enter__ = Mock(return_value=mock_conn)
        mock_conn.__exit__ = Mock(return_value=None)
        mock_conn.cursor.return_value.__enter__ = Mock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = Mock(return_value=None)
        mock_connect.return_value = mock_conn

        etl.create_schema()
        mock_cursor.execute.assert_called_once()

    def test_config_validation(self):
        required = [
            "SOURCE_URL",
            "REQUESTED_CRS",
            "TARGET_CRS",
            "DB_HOST",
            "EXTRACT_BATCH_SIZE",
            "LOAD_BATCH_SIZE",
        ]
        for key in required:
            assert key in TEST_CONFIG

    @pytest.mark.skip("Integration test - requires API")
    def test_api_connectivity(self):
        response = requests.get(
            f"{TEST_CONFIG['SOURCE_URL']}/query",
            params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
            timeout=10,
        )
        assert response.json()["count"] > 0

    @pytest.mark.skip("Integration test - requires DB")
    def test_db_connectivity(self):
        conn = psycopg2.connect(**TEST_CONFIG["database"])
        with conn.cursor() as cur:
            cur.execute("SELECT version();")
            assert "PostgreSQL" in cur.fetchone()[0]
        conn.close()


class TestDataValidation:
    def test_sample_data_structure(self):
        for feature in SAMPLE_FEATURES:
            assert "attributes" in feature and "geometry" in feature
            attrs = feature["attributes"]
            assert "objectid" in attrs and "generalname" in attrs
            geom = feature["geometry"]
            assert "x" in geom and "y" in geom


if __name__ == "__main__":
    result = subprocess.run(
        [sys.executable, "-m", "pytest", __file__, "-v", "--tb=short"],
        capture_output=True,
        text=True,
    )
    print(result.stdout)
    if result.stderr:
        print("STDERR:", result.stderr)
    sys.exit(result.returncode)
