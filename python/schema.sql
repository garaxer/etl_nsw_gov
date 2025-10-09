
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
            geometry GEOMETRY(POINT, 7844),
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
        