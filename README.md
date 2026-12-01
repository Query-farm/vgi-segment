<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Segment Sources, Destinations, Tracking Plans and Event Volume in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-segment/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-segment/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-segment/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-segment?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/segment/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-segment</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The Twilio Segment control plane as SQL, read-only, through the
[Segment Public API](https://docs.segmentapis.com/): which sources collect data and where
it goes, how warehouses and Reverse ETL syncs are doing, what the Protocols tracking plans
allow, how much traffic each source and event gets, and who changed what.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/segment/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'segment' AS segment (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-segment'
);

-- The sources table columns (binds only; create a segment secret and drop
-- LIMIT 0 for rows)
SELECT id, name, enabled, source_type FROM segment.main.sources LIMIT 0;

-- The tracking.properties columns (binds only; create a segment secret and
-- drop LIMIT 0 for rows)
SELECT event_name, property_name, data_type, is_required
FROM segment.tracking.properties
LIMIT 0;

-- All spaces
SELECT slug, name FROM segment.engage.spaces ORDER BY name;
```

## Documentation

- **[Orchard: Query Segment Sources, Destinations, Tracking Plans and Event Volume](https://query.farm/products/orchard/connectors/segment/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/segment/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make test-unit                 # bun unit tests (masking, JSON Schema flattening, windows, retries)
make test-sql                  # test/sql/*.test through Haybarn 2.0 (stdio)
make test-sql TRANSPORT=http   # …over HTTP (also: launch)
make check                     # everything CI runs
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
