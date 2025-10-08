# NSW Geospatial ETL Pipeline

A modern TypeScript Node.js ETL pipeline for extracting geospatial data from the NSW Features of Interest ESRI REST API, transforming it with coordinate reprojection, and loading it into PostgreSQL/PostGIS with streaming architecture to handle large datasets efficiently.

## Features

- **Streaming Architecture**: Memory-efficient processing without loading entire datasets
- **TypeScript**: Full type safety and modern ES modules
- **Coordinate Reprojection**: Supports transformation to GDA2020 (EPSG:7844)
- **Real-time Monitoring**: REST API for pipeline status and data visualization
- **Robust Error Handling**: Retry logic, validation, and comprehensive logging
- **Comprehensive Testing**: Unit and integration tests with Jest
- **Docker Ready**: Easy deployment and development setup

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│  ESRI Service   │───▶│   ETL Pipeline   │───▶│  PostgreSQL/    │
│  (NSW Features) │    │                  │    │  PostGIS        │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌──────────────────┐
                       │   REST API       │
                       │   (Monitoring)   │
                       └──────────────────┘
```

### ETL Components

1. **Extractor**: Streams data from ESRI REST API with pagination
2. **Transformer**: Converts geometries to WKT and reprojects coordinates
3. **Loader**: Batch inserts into PostgreSQL with spatial indexing

## Prerequisites

- Node.js 20+
- PostgreSQL 13+ with PostGIS extension
- TypeScript knowledge for development

## Quick Start

1. **Clone and install dependencies**:
```bash
git clone <repository-url>
cd nsw-geospatial-etl
npm install
```

2. **Set up environment**:
```bash
cp .env.example .env
# Edit .env with your PostgreSQL Aurora URL and credentials
```

3. **Build the project**:
```bash
npm run build
```

4. **Run the ETL pipeline**:
```bash
npm run etl
```

5. **Or start the API server**:
```bash
npm run api
```

## Configuration

Configuration is managed through `config/default.json` and environment variables:

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `DB_HOST` | PostgreSQL host | localhost |
| `DB_PORT` | PostgreSQL port | 5432 |
| `DB_NAME` | Database name | geospatial_etl |
| `DB_USER` | Database username | postgres |
| `DB_PASSWORD` | Database password | - |
| `ESRI_SERVICE_URL` | NSW Features service URL | (predefined) |
| `TARGET_CRS` | Target coordinate system | EPSG:7844 |
| `BATCH_SIZE` | Features per batch | 1000 |
| `LOG_LEVEL` | Logging level | info |

## API Endpoints

### Pipeline Control
- `GET /api/pipeline/status` - Get current pipeline status
- `POST /api/pipeline/start` - Start ETL pipeline

### Data Access
- `GET /api/data/count` - Get total feature count
- `GET /api/data/sample?limit=10` - Get sample features
- `GET /api/data/bounds` - Get geospatial bounds

### Monitoring
- `GET /health` - Health check
- `GET /api/test/connectivity` - Test ESRI service connectivity

## Database Schema

The pipeline creates a table `nsw_features_of_interest` with:

```sql
CREATE TABLE nsw_features_of_interest (
  id SERIAL PRIMARY KEY,
  geometry GEOMETRY(POINT, 4326),
  source_url TEXT NOT NULL,
  ingestion_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
  original_crs TEXT NOT NULL,
  transformed_crs TEXT,
  attributes JSONB NOT NULL
);
```

### Indexes
- Spatial index on geometry (GIST)
- GIN index on attributes JSONB

## Sample Queries

```sql
-- Count features by category
SELECT attributes->>'category' as category, COUNT(*) 
FROM nsw_features_of_interest 
GROUP BY attributes->>'category';

-- Find features within a bounding box
SELECT attributes->>'name', ST_AsText(geometry)
FROM nsw_features_of_interest
WHERE ST_Within(geometry, ST_MakeEnvelope(150.5, -34.0, 151.5, -33.0, 4326));

-- Get features within 1km of a point
SELECT attributes->>'name', ST_Distance(geometry, ST_Point(151.2093, -33.8688)::geography) as distance_m
FROM nsw_features_of_interest
WHERE ST_DWithin(geometry, ST_Point(151.2093, -33.8688)::geography, 1000)
ORDER BY distance_m;
```

## Testing

```bash
# Run all tests
npm test

# Run with coverage
npm run test:coverage

# Run in watch mode
npm run test:watch
```

## Development

```bash
# Start in development mode with hot reload
npm run dev

# Lint code
npm run lint

# Build for production
npm run build
```

## Validation & Monitoring

The pipeline includes comprehensive validation:

- **Feature Count Validation**: Compares source vs destination counts
- **Geometry Validation**: Checks for null geometries
- **Progress Monitoring**: Real-time progress logging
- **Error Tracking**: Detailed error reporting and retry logic

## Performance Considerations

- **Streaming**: Processes data in chunks to avoid memory issues
- **Batch Inserts**: Groups database writes for efficiency
- **Connection Pooling**: Manages database connections
- **Spatial Indexing**: Optimizes geospatial queries

## QGIS Integration

To visualize the data in QGIS:

1. Add PostGIS layer
2. Connection details: Use your PostgreSQL configuration
3. Select table: `nsw_features_of_interest`
4. Geometry column: `geometry`

## Production Deployment

For production deployment:

1. Set `NODE_ENV=production`
2. Configure proper PostgreSQL connection
3. Set up monitoring and alerting
4. Consider using PM2 for process management

## Troubleshooting

### Common Issues

**Database Connection Failed**
- Verify PostgreSQL is running and accessible
- Check credentials and network connectivity
- Ensure PostGIS extension is installed

**Memory Issues**
- Reduce `BATCH_SIZE` in configuration
- Monitor system resources during execution

**Slow Performance**
- Check database indexes
- Adjust batch size and connection pool settings
- Monitor network latency to ESRI service

## License

MIT License - see LICENSE file for details

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Run the test suite
5. Submit a pull request