# Changelog

## 0.1.1

- Queries (`analyze`, studies, the desktop app and the MCP server) now work without an internet connection. In 0.1.0 the first query made DuckDB download its Parquet extension (48 MB) into your home folder; it failed offline, and two runs starting together could collide. Parquet support is now part of the program, and DuckDB can no longer download or load extensions. You can delete the old copy: the `.duckdb` folder in your home folder, if no other program of yours uses DuckDB.
- Updated `serde_json` past its security advisories.
- Release files are built by GitHub Actions from the tagged source. Each release carries a build attestation and a list of all dependencies (SBOM).

## 0.1.0

First public build.
