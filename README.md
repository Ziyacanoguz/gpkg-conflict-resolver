# GPKG Conflict Resolver

This is a Python-based utility developed during my internship at KabArt Harita & Mühendislik for geographic data management and GPKG file schema updates.

The tool provides database synchronization history management and conflict resolution. It reads spatial data and change logs from a SQLite-based GeoPackage (`.gpkg`) file.

## Main Components & Functions

- **The Time Machine (`reconstruct_to_time`)**: Replays the history of changes (inserts, updates, deletes) in chronological order to rebuild the dataset state at a specific point in time.
- **Conflict Area Isolation**: Divides changes into the **Green Area** (reconstruction history before sync checkpoint) and the **Red Area** (future changes after the checkpoint, isolated for conflict resolution).
- **Schema Evolution**: Automatically detects new columns or geometry fields that were added in the transaction history and dynamically inserts them into the GeoDataFrame.
- **Log Reader (`read_gpkg_sync_tables_to_json`)**: Reads the last download time from `sync_metadata_{layer}` and the transaction logs from `sync_changes_{layer}`.
- **Safe Reset (`drop_layer_completely`)**: Removes a table and its GPKG system metadata to prevent constraint errors when overwriting layers.

## Technology Stack
- **Python 3**
- Libraries: `geopandas`, `shapely`, `pandas`, `pyogrio` / `fiona`, `sqlite3`

## Running Tests
Run the script to execute the mock tests for property column injection and geometry field evolution:
```bash
python utils_gpkg_resolver.py
```
