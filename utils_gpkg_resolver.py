#open folder olarak açarsanız iki dosyayı da bi foldera koyduktan sonra. kodda hata olmayacaktır.eğer direkt bu kodu açarsanız sadece kod error verecektir.
import json
from datetime import datetime, timezone
from typing import Dict, List, Any, Tuple
import hashlib
from shapely import wkt
import tempfile
import geopandas as gpd
import sqlite3
import os
import shutil
import pandas as pd
import glob
from anyio import open_file, to_thread
from typing import Any, Dict, List, Optional, Union

# --- PATCH START ---
# Helper function to handle time conversions safely
def convert_download_time(time_str):
    if time_str is None:
        return None
    # Converts an ISO format string (e.g., '2026-01-20T...') into a Python datetime object
    return datetime.fromisoformat(str(time_str))
# --- PATCH END ---

class GPKGConflictResolver:

    # The unique identifier for rows in the database
    row_guid = "fid"
    
    # List of system fields that should not be treated as user data
    exclude_fields = [
        'fid', 'last_updated', 'download_time', 'processing_timestamp', 
        'row_id', 'created_at', 'modified_at', 'updated_at',
        'timestamp', 'sync_time', 'import_date', 'geometry', 'geom'
    ]

    def __init__(self):
        self.change_history = []

    def read_gpkg_sync_tables_to_json(self, file_path: str, cls_name: str) -> Dict[str, Any]:
        """
        Reads the synchronization history (logs) from the GPKG file.
        It looks for two special tables:
        1. sync_metadata_{layer}: Contains the last download time.
        2. sync_changes_{layer}: Contains the history of all changes (inserts/updates).
        """
        sync_tables = {'changes': {}, 'metadata': {'download_time': None}}
        try:
            conn = sqlite3.connect(file_path)
            conn.row_factory = sqlite3.Row # Allows accessing columns by name
            
            # 1. Fetch the last download timestamp
            try:
                cursor = conn.execute(f"SELECT key, value FROM sync_metadata_{cls_name} WHERE key = 'download_time'")
                row = cursor.fetchone()
                if row:
                    sync_tables['metadata']['download_time'] = row['value']
            except sqlite3.OperationalError:
                pass # Metadata table might not exist yet, which is fine.

            # 2. Fetch the change logs (History)
            try:
                # We order by timestamp ASC to replay history from oldest to newest
                cursor = conn.execute(f"SELECT timestamp, userid, changed_features FROM sync_changes_{cls_name} ORDER BY timestamp ASC")
                for row in cursor:
                    # Store logs in a dictionary keyed by timestamp
                    sync_tables['changes'][row['timestamp']] = {
                        'userid': row['userid'],
                        'changed_features': json.loads(row['changed_features'])
                    }
            except sqlite3.OperationalError:
                pass # Changes table might not exist yet.
            
            conn.close()
        except Exception as e:
            print(f"Error reading GPKG metadata: {e}")
            return {'changes': {}, 'metadata': {'download_time': None}}
        return sync_tables
    
    def drop_layer_completely(self, gpkg_path, layer_name):
        """
        Safety Function: Completely removes a table and its references from the GeoPackage.
        This prevents 'Constraint Failed' errors when overwriting data.
        """
        with sqlite3.connect(gpkg_path) as conn:
            conn.execute(f'DROP TABLE IF EXISTS "{layer_name}"')
            # Clean up GPKG system tables
            conn.execute("DELETE FROM gpkg_contents WHERE table_name = ?", (layer_name,))
            conn.execute("DELETE FROM gpkg_geometry_columns WHERE table_name = ?", (layer_name,))
            conn.execute("DELETE FROM gpkg_data_columns WHERE table_name = ?", (layer_name,))
        
    def gpkg_to_gdfjson(self, tmp_path:str, cls_name: str) -> Dict[str, Any]:
        """
        Main Input Function:
        1. Reads the spatial data (GeoDataFrame).
        2. Reads the change logs (Metadata).
        Returns a dictionary containing both.
        """
        # Read the file using GeoPandas
        gdf = gpd.read_file(tmp_path, layer=cls_name)
        
        # Check if data exists and fix the index (fid)
        if gdf is not None and not gdf.empty:
            if self.row_guid not in gdf.columns:
                # If 'fid' is missing, we recreate the layer with proper IDs
                self.drop_layer_completely(tmp_path, cls_name)
                gdf.reset_index(drop=True, inplace=True)
                gdf.index = gdf.index + 1 # IDs start at 1
                gdf.reset_index(inplace=True)
                gdf.rename(columns={'index': self.row_guid}, inplace=True)
                # Save it back to ensure stability
                gdf.to_file(tmp_path, layer=cls_name, driver="GPKG", engine="pyogrio", mode='a', layer_options={'OVERWRITE': 'YES'})      
            else:
                gdf.set_index(self.row_guid, inplace=True)
        else:
            print(f"Skipping layer '{cls_name}': GeoDataFrame is empty.")

        # Fetch the logs
        meta = self.read_gpkg_sync_tables_to_json(tmp_path, cls_name)
        
        return {
            "gdf": gdf,
            "metadata": meta.get('metadata'),
            "changes": meta.get('changes')
        }

    def sort_by_date_keys(self, data_dict, reverse=False):
        """Helper to sort dictionary items chronologically."""
        return sorted(data_dict.items(), key=lambda x: convert_download_time(x[0]), reverse=reverse)
    
    def reconstruct_to_time(self, gdf_json: Dict[str, Any], download_time: datetime)-> Tuple[gpd.GeoDataFrame, Dict[str, Any]]:
        """
        THE TIME MACHINE FUNCTION (Core Logic)
        Replays the history of changes to rebuild the dataset at a specific point in time.
        
        **New Feature:** Schema Evolution (detects and adds new columns dynamically).
        """
        if download_time is None:
            download_time = datetime.now(timezone.utc)

        # Extract logs and the base dataset
        changed_actions = gdf_json.get('changes', {})
        recon_gdf = gdf_json.get("gdf").copy() # Work on a copy to protect original data

        # Set 'fid' as the index for faster lookups
        if self.row_guid in recon_gdf.columns:
            recon_gdf.set_index(self.row_guid, inplace=True)
        
        red_changes = {}
        # Sort changes from Oldest to Newest
        sorted_changes = self.sort_by_date_keys(changed_actions)

        # --- LOOP THROUGH TIME (Replaying History) ---
        for timestamp_str, change_group in sorted_changes:
            upload_time = convert_download_time(timestamp_str)
            userid = change_group.get('userid')
            changed_features = change_group.get('changed_features', [])
            
            # Determine if this change is in the "Red Area" (Future/Conflict) or "Green Area" (History)
            is_red_area = upload_time > download_time

            for change in changed_features:
                guid = change.get(self.row_guid)
                change_type = change.get('change_type')
                geom_diff = change.get('geometry', {})   # Geometry changes (location)
                prop_diff = change.get('properties', {}) # Attribute changes (name, type, etc.)

                if is_red_area:
                    # Capture future changes for conflict resolution (Standard Logic)
                    if guid not in red_changes:
                        red_changes[guid] = {'change_type': change_type, 'geometry': {}, 'properties': {}, 'timestamp': upload_time, 'userid': userid}
                    for key, val in geom_diff.items():
                        red_changes[guid]['geometry'][key] = val
                    for key, val in prop_diff.items():
                        red_changes[guid]['properties'][key] = val
                else:
                    # --- GREEN AREA: RECONSTRUCTION LOGIC ---
                    
                    # === [IMPROVEMENT 1] SCHEMA EVOLUTION FOR PROPERTIES ===
                    # Check if any property field is new, if so add it to the DataFrame
                    for prop_name in prop_diff.keys():
                        if prop_name not in recon_gdf.columns:
                            recon_gdf[prop_name] = None
                    
                    # === [IMPROVEMENT 2] SCHEMA EVOLUTION FOR GEOMETRY FIELDS ===
                    # Check if any geometry-related field (other than 'wkb') is new
                    for geom_field in geom_diff.keys():
                        if geom_field not in ['wkb'] and geom_field not in recon_gdf.columns:
                            recon_gdf[geom_field] = None

                    # Apply the specific change type
                    if change_type == 'insert':
                        # 1. Prepare properties
                        new_props = {k: v.get('new_value') for k, v in prop_diff.items()}
                        
                        # === [IMPROVEMENT 3] FILL MISSING COLUMNS WITH None ===
                        # Ensure all existing columns are present in the new row
                        for col in recon_gdf.columns:
                            if col not in new_props and col != 'geometry':
                                new_props[col] = None
                        
                        # 2. Prepare geometry
                        if 'wkb' in geom_diff:
                            new_props['geometry'] = wkt.loads(geom_diff.get('wkb', {}).get('new_value'))
                        
                        # 3. Add the new row
                        new_row = pd.DataFrame([new_props], index=[guid])
                        recon_gdf = pd.concat([recon_gdf, new_row])

                    elif change_type == 'update':
                        if guid in recon_gdf.index:
                            # Update attributes
                            for attr, detail in prop_diff.items():
                                recon_gdf.at[guid, attr] = detail.get('new_value')
                            # Update geometry if present
                            if 'wkb' in geom_diff:
                                wkt_str = geom_diff['wkb'].get('new_value')
                                recon_gdf.at[guid, 'geometry'] = wkt.loads(wkt_str)

                    elif change_type == 'delete':
                        # Remove the row
                        if guid in recon_gdf.index:
                            recon_gdf.drop(guid, inplace=True)

        # Reset index back to normal column before returning
        recon_gdf.reset_index(inplace=True)
        recon_gdf.rename(columns={'index': self.row_guid}, inplace=True)
        
        return recon_gdf, red_changes

# ==========================================
# TEST SCENARIO 1: MULTI-COLUMN EVOLUTION CHECK
# ==========================================
if __name__ == "__main__":
    print("\n" + "#"*60)
    print("   TEST SCENARIO 1: MULTI-COLUMN EVOLUTION (PROPERTIES)   ")
    print("#"*60 + "\n")
    
    resolver = GPKGConflictResolver()
    gpkg_file = "data_geopackage.gpkg"
    layer_name = "Points" 
    
    try:
        # 1. READ RAW DATA (BEFORE)
        data = resolver.gpkg_to_gdfjson(gpkg_file, layer_name)
        initial_columns = set(data['gdf'].columns)
        
        print(f"--- [STEP 1] INITIAL STATE (Before) ---")
        print(f"Column Count : {len(initial_columns)}")
        print(f"Columns      : {sorted(list(initial_columns))}")
        print("-" * 40)

        # --- MOCK DATA INJECTION (SIMULATION) ---
        print("\n>> ⚠️  INJECTING SIMULATED DATA: Adding 'ProjectManager' AND 'PriorityLevel'...\n")
        
        fake_timestamp = "2026-05-01T12:00:00+00:00"
        fake_change = {
            'userid': 'Senior_System_Architect',
            'changed_features': [
                {
                    'fid': 1, 
                    'change_type': 'update',
                    'properties': {
                        # NEW COLUMN 1: A Text Field
                        'ProjectManager': {'old_value': None, 'new_value': 'Engineer Eda'},
                        # NEW COLUMN 2: A Categorical Field
                        'PriorityLevel':  {'old_value': None, 'new_value': 'Critical'}
                    }
                }
            ]
        }
        # Inject the fake change into the dataset
        data['changes'][fake_timestamp] = fake_change
        # ----------------------------------------

        # 2. APPLY CHANGES (PROCESS)
        # We simulate a future date to ensure our fake change is included
        future_time_simulation = datetime.fromisoformat("2027-01-01T00:00:00+00:00")
        
        print(f">> Processing changes (Real + Simulated) to date 2027-01-01...\n")
        
        recon_gdf, conflicts = resolver.reconstruct_to_time(data, future_time_simulation)
        final_columns = set(recon_gdf.columns)
        
        # 3. FINAL STATE (AFTER)
        print(f"--- [STEP 2] FINAL STATE (After) ---")
        print(f"Column Count : {len(final_columns)}")
        print(f"Columns      : {sorted(list(final_columns))}")
        print("-" * 40)
        
        # 4. DELTA REPORT (Comparing Before vs After)
        print("\n" + "="*40)
        print("          RESULT REPORT          ")
        print("="*40)
        
        new_cols = final_columns - initial_columns
        
        if new_cols:
            print(f"✅ SUCCESS: {len(new_cols)} NEW fields detected and added!")
            for col in sorted(list(new_cols)):
                print(f"   -> [NEW COLUMN] {col}")
                
            print("\nSample Data (Showing New Column Values):")
            # Construct a view to show ID, Name and New Columns
            cols_to_show = ['fid'] + list(new_cols)
            if 'Name' in recon_gdf.columns:
                cols_to_show.insert(1, 'Name')
                
            print(recon_gdf[cols_to_show].head(1))
            
        else:
            print("❌ FAILURE: No new columns were detected.")

    except Exception as e:
        print(f"\nERROR OCCURRED: {e}")
        import traceback
        traceback.print_exc()

    # ==========================================
    # TEST SCENARIO 2: GEOMETRY FIELD EVOLUTION
    # ==========================================
    print("\n\n" + "#"*60)
    print("   TEST SCENARIO 2: GEOMETRY FIELD EVOLUTION   ")
    print("#"*60 + "\n")
    
    try:
        # 1. READ RAW DATA AGAIN (BEFORE)
        data2 = resolver.gpkg_to_gdfjson(gpkg_file, layer_name)
        initial_columns2 = set(data2['gdf'].columns)
        
        print(f"--- [STEP 1] INITIAL STATE (Before) ---")
        print(f"Column Count : {len(initial_columns2)}")
        print(f"Columns      : {sorted(list(initial_columns2))}")
        print("-" * 40)

        # --- MOCK DATA INJECTION FOR GEOMETRY FIELD ---
        print("\n>> ⚠️  INJECTING SIMULATED GEOMETRY DATA: Adding 'elevation' field...\n")
        
        fake_timestamp2 = "2026-06-15T14:30:00+00:00"
        fake_change2 = {
            'userid': 'GIS_Specialist',
            'changed_features': [
                {
                    'fid': 1, 
                    'change_type': 'update',
                    'geometry': {
                        # NEW GEOMETRY-RELATED FIELD (not wkb)
                        'elevation': {'old_value': None, 'new_value': 1250.5}
                    },
                    'properties': {}
                }
            ]
        }
        # Inject the fake geometry change
        data2['changes'][fake_timestamp2] = fake_change2
        # ----------------------------------------

        # 2. APPLY CHANGES (PROCESS)
        future_time_simulation2 = datetime.fromisoformat("2027-01-01T00:00:00+00:00")
        
        print(f">> Processing changes (Real + Simulated) to date 2027-01-01...\n")
        
        recon_gdf2, conflicts2 = resolver.reconstruct_to_time(data2, future_time_simulation2)
        final_columns2 = set(recon_gdf2.columns)
        
        # 3. FINAL STATE (AFTER)
        print(f"--- [STEP 2] FINAL STATE (After) ---")
        print(f"Column Count : {len(final_columns2)}")
        print(f"Columns      : {sorted(list(final_columns2))}")
        print("-" * 40)
        
        # 4. DELTA REPORT
        print("\n" + "="*40)
        print("          RESULT REPORT          ")
        print("="*40)
        
        new_cols2 = final_columns2 - initial_columns2
        
        if new_cols2:
            print(f"✅ SUCCESS: {len(new_cols2)} NEW geometry field detected and added!")
            for col in sorted(list(new_cols2)):
                print(f"   -> [NEW GEOMETRY FIELD] {col}")
                
            print("\nSample Data (Showing New Geometry Field):")
            cols_to_show2 = ['fid'] + list(new_cols2)
            if 'Name' in recon_gdf2.columns:
                cols_to_show2.insert(1, 'Name')
                
            print(recon_gdf2[cols_to_show2].head(1))
            
        else:
            print("❌ FAILURE: No new geometry fields were detected.")

    except Exception as e:
        print(f"\nERROR OCCURRED: {e}")
        import traceback
        traceback.print_exc()