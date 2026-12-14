# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# 
# # 📥 Imports
#  
# This cell loads the necessary libraries and modules, including standard utilities, third-party dependencies, and internal helper functions. These imports provide the required functionality for authentication, data processing, and API requests.


# CELL ********************

import os
import struct
import time
import uuid
import com.microsoft.sqlserver.jdbc.spark
from datetime import datetime
from typing import Dict, List, Any, Optional, Union


from sempy.fabric import list_items, FabricRestClient
import notebookutils
from notebookutils import mssparkutils
import pyodbc

from pyspark.sql import SparkSession, DataFrame, Row
from pyspark.sql import functions as F

from pyspark.sql.functions import to_json
from pyspark.errors import AnalysisException
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, IntegerType, TimestampType, ArrayType, MapType
from delta.tables import *
import requests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # DataFrameProcessor
# **Overview**
# DataFrameProcessor manages Spark DataFrames and table operations across Lakehouse Delta tables, SQL Warehouses, and Fabric SQL Databases.
# Use backend='lakehouse' for Lakehouse operations (the default), or backend='sql_database' and set lh to the SQL Database display name.
# SQL Database and Warehouse lookups use the workspace running this notebook; no workspace ID needs to be specified.
# 
# **Attributes**
# * backend (str) - 'lakehouse' or 'sql_database'
# * spark (SparkSession) - Spark session used for DataFrame and Lakehouse operations
# * lh (str) - Lakehouse/table database name; for backend='sql_database', the SQL Database display name
# * table_schema (str) - Schema containing the target table
# * table_name (str) - Target table name
# * full_table_name (str) - Table name in {lh}.{schema}.{table} format
# * column_schema (StructType) - Table schema supplied at construction or resolved from a global schema variable
# * column_names (list[str]) - Column names derived from column_schema
# * watermark_ts_column (str) - Timestamp column used for Lakehouse watermark tracking (default: 'load_time')
# 
# **Core Methods**
# Schema and table utilities:
# * table_is_empty_or_nonexistent(): Checks whether the target table is missing or empty
# * get_schema(): Retrieves the schema from a matching global schema variable
# * add_missing_columns() / cast_dataframe_to_schema(): Aligns DataFrame columns and types with column_schema
# * select_reorder_columns(): Selects columns in schema order, optionally adding missing columns as nulls
# * create_empty_dataframe(): Creates an empty DataFrame with column_schema
# * ensure_lh_schema_exists(): Ensures the target schema exists for the selected backend
# 
# Data loading:
# * load_table(): Loads the full target table
# * load_table_incremental(): Loads all rows or rows newer than max_time; returns (DataFrame, row_count)
# * load_table_conditionally(): Loads all rows or applies a Spark filter condition; returns (DataFrame, row_count)
# * filter_table_by_timestamp(): Filters by timestamp and uses y/m/d partition pruning when available; missing timestamp columns leave the DataFrame unfiltered
# * get_last_date(): Returns the maximum value in the requested table column
# 
# Watermarks (Lakehouse backend only):
# * get_watermark(): Retrieves the last loaded timestamp, or None when no watermark is available
# * reset_watermark(): Drops the target table's watermark checkpoint
# * save_to_table(), merge_dataframe_to_table(), and merge_dataframe_to_table_with_protection() update the watermark by default
# 
# Saving and merging:
# * save_to_table(): Saves a DataFrame, creating or evolving the target table and optionally partitioning it
# * merge_dataframe_to_table(): Merges by one or more keys, with update, overwrite, and update-only options
# * merge_dataframe_to_table_with_protection(): Merges while protecting matching target rows from updates
# * merge_to_sql_warehouse(): Performs a staged SQL Warehouse or SQL Database merge, replacement, or delete-on-miss operation
# * append_to_sql_warehouse(): Appends rows to a SQL Warehouse or SQL Database
# * delete_from_sql_warehouse(): Deletes rows matching a SQL condition
# 
# 
# * cast_dataframe_to_schema(): Casts DataFrame columns to match target schema
# * select_reorder_columns(): Reorders DataFrame columns to match schema layout


# CELL ********************

spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
spark.conf.set("datetimeRebaseMode", "LEGACY")

def _get_current_workspace_id() -> str:
    """Return the workspace ID for the workspace running this notebook."""
    workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
    if not workspace_id:
        raise RuntimeError("Unable to determine the current workspace from notebook runtime context.")
    return workspace_id


class DataFrameProcessor():
    """Manage DataFrames and table operations using the selected SQL backend.

    SQL Database connections resolve their workspace from the current notebook
    runtime context; no workspace ID needs to be specified.
    """
    
    def __init__(self, table_name: str = None, table_schema: str =None, lh: str =None, column_schema = None, watermark_ts_column: str ='load_time', backend: str ='lakehouse'):
        if backend not in ('lakehouse', 'sql_database'):
            raise ValueError(f"Unsupported backend: {backend}")
        self.backend = backend
        self._sql_endpoint = None
        self.spark = spark
        self.table_name = table_name
        self.table_schema = table_schema
        self.lh = lh
        self.full_table_name = f"{lh}.{table_schema}.{table_name}"
        self.column_schema = column_schema or self.get_schema()
        self.column_names = [f.name for f in self.column_schema.fields] if self.column_schema else []
        self.watermark_ts_column = watermark_ts_column

    @staticmethod
    def _sql_identifier(name):
        """Validate and bracket-quote a SQL identifier, escaping closing brackets."""
        if not isinstance(name, str) or not name or len(name) > 128:
            raise ValueError(f"Invalid SQL identifier: {name!r}")
        return '[' + name.replace(']', ']]') + ']'

    def _sql_table_name(self, table=None):
        """Return a quoted name in the instance's schema, optionally overriding its table."""
        return f"{self._sql_identifier(self.table_schema)}.{self._sql_identifier(table or self.table_name)}"

    def _resolve_sql_endpoint(self):
        """Resolve and cache SQL Database connection metadata in the current workspace.

        Match lh against the Fabric display name and retain the physical database
        name, server, port, and JDBC URL. Reject missing or ambiguous matches and
        invalid connection metadata; authentication tokens are not cached.
        """
        if self._sql_endpoint is None:
            workspace_id = _get_current_workspace_id()
            client = FabricRestClient()
            path = f"v1/workspaces/{workspace_id}/sqlDatabases"
            matches = []
            while path:
                page = client.get(path_or_url=path).json()
                matches.extend(item for item in page.get('value', []) if item['displayName'] == self.lh)
                path = page.get('continuationUri')
            if len(matches) != 1:
                raise ValueError(f"Expected one SQL Database named '{self.lh}', found {len(matches)}.")
            details = client.get(path_or_url=f"v1/workspaces/{workspace_id}/sqlDatabases/{matches[0]['id']}").json()
            properties = details['properties']
            server, separator, port = properties['serverFqdn'].partition(',')
            port = port if separator else '1433'
            database = properties['databaseName']
            if not server or not database or not port.isdigit() or not 1 <= int(port) <= 65535:
                raise ValueError("Invalid SQL Database connection metadata.")
            if any(character in server + database for character in ';{}\r\n'):
                raise ValueError("Unsafe SQL Database connection metadata.")
            self._sql_endpoint = {
                'server': server, 'port': port, 'database': database,
                'url': f"jdbc:sqlserver://{server}:{port};databaseName={database};encrypt=true;trustServerCertificate=false;"
            }
        return self._sql_endpoint

    def _sql_connection(self):
        """Open a transactional ODBC connection for the selected SQL backend."""
        if self.backend != 'sql_database':
            return connect_to_warehouse(self.lh)
        endpoint = self._resolve_sql_endpoint()
        return _connect_to_sql(f"{endpoint['server']},{endpoint['port']}", endpoint['database'])

    def _sql_execute(self, statement, parameters=(), fetch=False):
        """Execute a parameterized SQL batch, committing only after all results finish.

        Return the first result set's rows when fetch=True, otherwise None.
        Roll back on failure and always close the cursor and connection.
        """
        connection = self._sql_connection()
        try:
            cursor = connection.cursor()
            try:
                if self.backend == 'sql_database':
                    cursor.execute('SET XACT_ABORT ON')
                cursor.execute(statement, *parameters)
                result = cursor.fetchall() if fetch else None
                while cursor.nextset():
                    pass
                connection.commit()
                return result
            finally:
                cursor.close()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _sql_exists(self):
        """Return whether SQL metadata exposes the instance's table to this identity."""
        name = self._sql_table_name()
        return self._sql_execute("SELECT OBJECT_ID(?, 'U')", (name,), fetch=True)[0][0] is not None

    def _sql_ensure_schema(self, schema):
        """Create the quoted SQL schema if absent, propagating DDL errors."""
        name = self._sql_identifier(schema)
        statement = f"CREATE SCHEMA {name}".replace("'", "''")
        self._sql_execute(f"IF SCHEMA_ID(?) IS NULL EXEC(N'{statement}')", (schema,))

    def _sql_reader(self):
        """Configure a Spark SQL connector reader with an explicit URL and fresh token."""
        return self.spark.read.option('url', self._resolve_sql_endpoint()['url']).option(
            'accessToken', _get_sql_token_from_notebook_identity()
        )

    def _sql_write(self, df, table, mode='append'):
        """Bulk-write df using the selected SQL backend's Spark connector.

        Warehouses use synapsesql; SQL Databases use mssql with an explicit
        endpoint, fresh token, and duplicate-safe connector retries.
        Transactional replacement uses merge_to_sql_warehouse.
        """
        if self.backend != 'sql_database':
            df.write.mode(mode).synapsesql(table)
            return
        df.write.mode(mode).option('url', self._resolve_sql_endpoint()['url']).option(
            'accessToken', _get_sql_token_from_notebook_identity()
        ).option('reliabilityLevel', 'NO_DUPLICATES').mssql(table)

    

    def table_is_empty_or_nonexistent(self) -> bool:
        """Check if table exists and contains data."""
        if self.backend == 'sql_database':
            return not self._sql_exists() or not self._sql_execute(
                f"SELECT TOP (1) 1 FROM {self._sql_table_name()}", fetch=True
            )
        try:
            exists = self.spark.catalog.tableExists(self.full_table_name)
        except Exception as e:
            raise Exception(f"Failed to lookup table: {e}")
        if not exists:
            return True
            # Efficient emptiness check: try fetching one row
        try:
            # Using SQL to be robust across views/tables
            has_row = self.spark.sql(f"SELECT 1 FROM {self.full_table_name} LIMIT 1").head(1)
            return len(has_row) == 0
        except Exception as e:
            raise Exception(f"Failed to query table: {e}")

    @staticmethod
    def _get_schema(table_name) -> StructType:
        """Retrieve table schema from global schema variables."""
        schema_var_name = table_name.upper()
        schema = globals().get(schema_var_name)
        return schema

    def get_schema(self, table_name=None) -> StructType:
        """Retrieve table schema from global schema variables."""
        table_name = table_name or self.table_name
        return self._get_schema(table_name)

    def add_missing_columns(self, df):
        """Add missing columns from schema with null values."""
        if not self.column_schema:
            log_message(f"No schema found for {self.table_name}, skipping missing column addition", type="warning")
            return df
        original_columns = df.columns
        for field in self.column_schema.fields:
            if field.name not in original_columns:
                log_message(f"Column '{field.name}' missing in DataFrame; adding with default values", type="info")
                if isinstance(field.dataType, MapType):
                    # For MapType, add an empty map instead of null
                    df = df.withColumn(field.name, F.create_map().cast(field.dataType))
                else:
                    # For all other types, add a null value
                    df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
        return df

    def cast_dataframe_to_schema(self, df):
        """
        Cast all columns of a PySpark DataFrame based on a StructType schema.
        """
        
        # Get the current DataFrame columns
        df_columns = set(df.columns)
        schema = self.column_schema
        if not schema:
            raise Exception(f"No schema found for {self.table_name}")

        # Iterate through each field in the schema
        for field in schema.fields:
            column_name = field.name
            target_type = field.dataType
            
            # Only cast if the column exists in the DataFrame
            if column_name in df_columns:
                current_type = dict(df.dtypes)[column_name]
                if current_type == target_type.simpleString():
                    continue
                log_message(f"Casting column {column_name} to {target_type}...")
                try:
                    if target_type != ArrayType(StringType()):
                        df = df.withColumn(column_name, F.col(column_name).cast(target_type))
                    else:
                        df = df.withColumn(column_name, F.split(F.col(column_name), r"\s*,\s*"))
                
                except AnalysisException:
                    log_message(f"Failed to cast column {column_name} to {target_type}. Adding as NULL", "warning")
                    df = df.withColumn(column_name, F.lit(None).cast(target_type))

        return df

    def select_reorder_columns(self, df: DataFrame, add_with_null=False) -> DataFrame:
        schema = self.column_schema
        if schema is None:
            log_message("Schema not loaded, skipping column reordering", type="warning")
            return df
        log_message("Reordering columns to match schema layout...")
        if add_with_null:
            df = self.add_missing_columns(df)
            cols = self.column_names
        else:
            cols = [col for col in  self.column_names if col in df.columns]
        return df.select(cols)
    
    def create_empty_dataframe(self) -> DataFrame:
        """Create an empty DataFrame with the same schema as the input."""
        schema = self.column_schema
        return self.spark.createDataFrame([], schema)

    def _watermark_table_name(self) -> str:
        return f"{self.lh}.watermarks.{self.table_schema}_{self.table_name}"

    def reset_watermark(self) -> None:
        """Ensure the watermark schema exists and remove this table's checkpoint."""
        if self.backend == 'sql_database':
            return
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.lh}.watermarks")
        self.spark.sql(f"DROP TABLE IF EXISTS {self._watermark_table_name()}")

    def get_watermark(self):
        """Get the lakehouse watermark, or return None without I/O for SQL Databases."""
        if self.backend == 'sql_database':
            return None
        watermark_table = self._watermark_table_name()
        try:
            df_watermark = self.spark.read.table(watermark_table)
            last_loaded_time = df_watermark.agg(F.max("last_loaded_time")).collect()[0][0]
            log_message(f"Last loaded time from watermark table: {last_loaded_time}")
            return last_loaded_time
        except Exception as e:
            log_message(f"Watermark table '{watermark_table}' not found or error reading: {e}", type="warning")
            return None
        
    def _write_watermark(self, df: DataFrame) -> None:
        """Update the lakehouse watermark; SQL Databases skip this operation entirely."""
        if self.backend == 'sql_database':
            return
        watermark_table = self._watermark_table_name()

        # write the max timestamp from the dataframe to watermark table
        try:
            df_watermark_time = df.agg(F.max(self.watermark_ts_column).alias("last_loaded_time"))
            if df_watermark_time.filter(df_watermark_time.last_loaded_time.isNull()).isEmpty(): 
                (df_watermark_time.write
                    .mode("overwrite")
                    .option("mergeSchema", "true")
                    .format("delta")
                    .saveAsTable(watermark_table))
                log_message(f"Watermark table '{watermark_table}' updated", type="success")
        except Exception as e:
            log_message(f"Error writing to watermark table '{watermark_table}': {e}", type="error")
            raise

    def filter_table_by_timestamp(self, df: DataFrame, timestamp_column: str, last_timestamp: datetime):
        """Filter DataFrame for records newer than timestamp, using partition pruning when available."""
        df_columns = df.columns
        if timestamp_column in df_columns:
            # check if partition columns are present in the dataframe
            partition_columns = ["y", "m", "d"]
            
            if all(col in df_columns for col in partition_columns):
                log_message(f"Applying partitioned incremental filter on {timestamp_column} > {last_timestamp}")
                df = df.filter(
                    (F.col(timestamp_column) > last_timestamp) &
                    (F.concat_ws("-", F.col("y"), F.col("m"), F.col("d")).cast("date") >= F.lit(last_timestamp.date()))
                )
            else:
                log_message(f"Applying incremental filter on {timestamp_column} > {last_timestamp}")
                df = df.filter(F.col(timestamp_column) > last_timestamp)
            return df
        # Else, load full table
        else:
            log_message(f"No '{timestamp_column}' column found, loading full raw table", type="warning")
            return df
        
    def load_table(self) -> DataFrame:
        """Load full table data."""
        try:
            log_message(f"Loading from table: '{self.full_table_name}'")
            if self.backend == 'sql_database':
                return self._sql_reader().mssql(self._sql_table_name())
            df = self.spark.read.table(self.full_table_name)
            return df
    
        except Exception as e:
            log_message(f"Error loading raw table '{self.full_table_name}': {e}", type="critical")
            raise

    def load_table_incremental(self, incremental_column: str = None, max_time: datetime = None) -> DataFrame:
        """Load table data incrementally based on timestamp, or full table if no max_time provided."""
        incremental_column = incremental_column or 'load_time'
        try:
            df = self.load_table()
            if max_time:
                log_message(f"Max time in source: {max_time}")
                # Apply incremental filter if incremental_column exists
                df = self.filter_table_by_timestamp(df, incremental_column, max_time)
            else:
                log_message(f"No max_time supplied, loading full source table", type="info")
            
            row_count = df.count()
            log_message(f"Loaded {row_count} new records", type="success")
            return df, row_count
    
        except Exception as e:
            log_message(f"Error loading raw table '{self.full_table_name}': {e}", type="critical")
            raise
    
    def load_table_conditionally(self, condition: str = None) -> DataFrame:
        """Load table data incrementally based on timestamp, or full table if no max_time provided."""
        try:
            df = self.load_table()
            if str(condition):
                log_message(f"Loading table based on {condition}")
                # Apply incremental filter if incremental_column exists
                df = df.filter(condition)
            else:
                log_message(f"No condition supplied, loading full source table", type="info")
            
            row_count = df.count()
            log_message(f"Loaded {row_count} new records", type="success")
            return df, row_count
    
        except Exception as e:
            log_message(f"Error loading raw table '{self.full_table_name}': {e}", type="critical")
            raise

    def get_last_date(self, date_column):
        """Get the maximum date from specified column in the target table."""
        max_date = None
        dest_df = self.load_table() if self.backend == 'sql_database' else self.spark.read.table(self.full_table_name)
        if date_column in dest_df.columns:
            result = dest_df.agg(F.max(date_column)).collect()
            if result and result[0][0]:
                max_date = result[0][0]
                log_message(f"Max time in source: {max_date}")
        return max_date
    
    def ensure_lh_schema_exists(self):
        """Ensure that the lakehouse and schema exist."""
        if self.backend == 'sql_database':
            self._sql_ensure_schema(self.table_schema)
            return
        try:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.lh}.{self.table_schema}")
            log_message(f"Schema '{self.lh}.{self.table_schema}' verified/created", type="info")
        except Exception as e:
            log_message(f"Error creating schema '{self.lh}.{self.table_schema}': {e}", type="warning")

    def save_to_table(self, spark_df: DataFrame, mode: str ="append", partitioned_by=["y", "m", "d"], path=None, update_watermark=True) -> None:
        """
        Save DataFrame to Delta table with automatic schema creation and partitioning.
        
        Parameters:
        -----------
        spark_df : DataFrame
            The PySpark DataFrame to save to the table
        mode : str, default="append"
            Write mode for saving data. Options: "append", "overwrite", "ignore", "error".
            Automatically set to "overwrite" if target table is empty or non-existent.
        partitioned_by : list, default=["y", "m", "d"]
            List of column names to partition the table by. Only columns that exist 
            in the DataFrame will be used for partitioning. Set to None to disable partitioning.
        path : str, optional
            Custom table path to save to. If None, uses the instance's full_table_name.
        update_watermark : bool, default=True
            Whether to update the watermark table with the latest timestamp from the saved data.
            Uses the watermark_ts_column for timestamp tracking.
            Ignored for SQL Databases, which never use watermark tables.
            """
        if self.backend == 'sql_database':
            if path and path not in (self.full_table_name, f"{self.table_schema}.{self.table_name}", self._sql_table_name()):
                raise ValueError("SQL path overrides must identify the instance's own table.")
            if mode not in ('append', 'overwrite', 'ignore', 'error', 'errorifexists'):
                raise ValueError(f"Unsupported SQL write mode: {mode}")
            existing = self._sql_exists()
            if existing and mode == 'ignore':
                return
            if existing and mode in ('error', 'errorifexists'):
                raise ValueError(f"SQL table {self._sql_table_name()} already exists.")
            if mode == 'overwrite':
                self.merge_to_sql_warehouse(spark_df, key_column=None, replace_all=True)
            else:
                self.ensure_lh_schema_exists()
                self._sql_write(spark_df, self._sql_table_name(), mode)
            log_message(f"Table '{self.full_table_name}' saved successfully", type='success')
        else:
            path = self.full_table_name if not path else path

            # Check if schema exists, create if not
            if self.table_schema:
                self.ensure_lh_schema_exists()

            if self.table_is_empty_or_nonexistent():
                mode = "overwrite"
            
            cols = set(spark_df.columns) 
            partitioned_by = [i for i in partitioned_by if i in cols] if partitioned_by else None

            schema_evolutions = 'overwriteSchema' if mode=='overwrite' else 'mergeSchema'

            try:
                if partitioned_by:
                    (spark_df.write
                                .partitionBy(partitioned_by)
                                .format("delta")
                                .option(schema_evolutions, True)
                                .mode(mode)                                                                                                                                                                                                 
                                .saveAsTable(path))
                else:
                    (spark_df.write
                                .format("delta")
                                .option(schema_evolutions, True)
                                .mode(mode)                                                                                                                                                                                                 
                                .saveAsTable(path))
                log_message(f"Table '{path}' saved successfully", type="success")
                if update_watermark:
                    self._write_watermark(spark_df)
                return
            except Exception as e:
                log_message(f"Error saving table '{path}': {e}", type="error")
                raise e
    
    def _delete_records(self, key_column: str | List[str], key_values: List[Any]) -> None:
        # Handle single column vs multiple columns
        if isinstance(key_column, str):
            # Single column case
            keys_list = "', '".join([str(val) for val in key_values])
            delete_condition = f"{key_column} IN ('{keys_list}')"
        else:
            # Multiple columns case - build compound condition
            if not key_values:
                return
            
            conditions = []
            for key_tuple in key_values:
                if isinstance(key_tuple, (list, tuple)) and len(key_tuple) == len(key_column):
                    # Build condition for this specific combination of key values
                    tuple_conditions = []
                    for i, col in enumerate(key_column):
                        tuple_conditions.append(f"{col} = '{key_tuple[i]}'")
                    conditions.append(f"({' AND '.join(tuple_conditions)})")
                else:
                    raise ValueError(f"Key value {key_tuple} doesn't match the number of key columns {len(key_column)}")
            
            delete_condition = " OR ".join(conditions)
        
        # Execute delete operation
        self.spark.sql(f"""
            DELETE FROM {self.full_table_name}
            WHERE {delete_condition}
        """)
        
    def merge_dataframe_to_table(self,
        source_df: DataFrame,
        key_column: str | List[str],
        update_on_match: bool = True,
        overwrite_on_match: bool = False,
        update_only: bool = False,
        partitioned_by: List[str] = ["y", "m", "d"],
        update_watermark: bool = True
    ) -> None:
        """
        Merge a PySpark DataFrame into a Fabric lakehouse Delta table.
        
        Parameters:
        -----------
        source_df : DataFrame
            Source DataFrame to merge
        key_column : str | List[str]
            Column name to use as merge key
        update_on_match : bool
            Whether to update existing records when matched (default: True)
        overwrite_on_match : bool
            Whether to overwrite existing records when matched (default: False)
        update_only : bool, default=False
            When True, skip inserting unmatched source rows; only existing target rows are updated.
            Requires update_on_match=True and is incompatible with overwrite_on_match.
        partitioned_by : list, default=["y", "m", "d"]
            List of column names to partition the table by. Only columns that exist 
            in the DataFrame will be used for partitioning. Set to None to disable partitioning.
        update_watermark : bool, default=True
            Whether to update the watermark table with the latest timestamp from the saved data.
            Uses the watermark_ts_column for timestamp tracking.
            Ignored for SQL Databases, which never use watermark tables.
        """
        if update_only and not update_on_match:
            raise ValueError("update_only requires update_on_match=True")
        if update_only and overwrite_on_match:
            raise ValueError("update_only cannot be combined with overwrite_on_match")

        if self.backend == 'sql_database':
            return self.merge_to_sql_warehouse(
                source_df, key_column, update_on_match=update_on_match,
                overwrite_on_match=overwrite_on_match, update_only=update_only
            )
        if self.table_schema:
            self.ensure_lh_schema_exists()

        target_table_name = self.full_table_name
        
        # Validate and filter partition columns
        cols = set(source_df.columns)
        partitioned_by = [i for i in partitioned_by if i in cols] if partitioned_by else None
        
        try:      
            if self.table_is_empty_or_nonexistent():
                if update_only:
                    # Nothing to update against; skip table creation entirely
                    log_message(f"Table {target_table_name} does not exist and update_only=True; skipping merge.", type="warning")
                    return
                # If table doesn't exist, create it by saving the DataFrame
                log_message(f"Table {target_table_name} does not exist. Creating new table.")
                if partitioned_by:
                    source_df.write \
                        .partitionBy(partitioned_by) \
                        .format("delta") \
                        .mode("overwrite") \
                        .saveAsTable(target_table_name)
                else:
                    source_df.write \
                        .format("delta") \
                        .mode("overwrite") \
                        .saveAsTable(target_table_name)
                log_message(f"Table {target_table_name} created successfully.", type="success")
            
            elif overwrite_on_match:
                # Load the target  table
                target_table = spark.read.table(target_table_name)

                # Get existing records for the invoice headers we're processing
                if isinstance(key_column, str):
                    # Single column case
                    existing_keys = target_table.select(key_column).distinct().collect()
                    existing_keys_values = [row[key_column] for row in existing_keys]
                else:
                    # Multiple columns case
                    existing_keys = target_table.select(*key_column).distinct().collect()
                    existing_keys_values = [tuple(row[col] for col in key_column) for row in existing_keys]

                if existing_keys_values:
                    self._delete_records(key_column, existing_keys_values)
                    key_col_str = key_column if isinstance(key_column, str) else ', '.join(key_column)
                    log_message(f"Deleted existing records in {key_col_str}")

                # Insert all new records
                if partitioned_by:
                    source_df.write \
                        .partitionBy(partitioned_by) \
                        .format("delta") \
                        .mode("append") \
                        .option("mergeSchema", "true") \
                        .saveAsTable(target_table_name)
                else:
                    source_df.write \
                        .format("delta") \
                        .mode("append") \
                        .option("mergeSchema", "true") \
                        .saveAsTable(target_table_name)
            else:
                # Load the target Delta table
                target_table = DeltaTable.forName(spark, target_table_name)

                # Build merge condition based on key_column type
                if isinstance(key_column, str):
                    # Single column case
                    merge_condition = f"target.{key_column} = source.{key_column}"
                else:
                    # Multiple columns case
                    conditions = [f"target.{col} = source.{col}" for col in key_column]
                    merge_condition = " AND ".join(conditions)

                # Build merge operation
                merge_builder = target_table.alias("target") \
                    .merge(
                        source_df.alias("source"),
                        merge_condition
                    )
                
                # Define what to do when matched
                if update_on_match:
                    merge_builder = merge_builder.whenMatchedUpdateAll()
                
                # Define what to do when not matched (insert all), unless update_only is set
                if not update_only:
                    merge_builder = merge_builder.whenNotMatchedInsertAll()
                
                # Execute the merge
                merge_builder.withSchemaEvolution().execute()
                
            log_message(f"Successfully merged DataFrame into {target_table_name}", type="success")
            if update_watermark:
                self._write_watermark(source_df)
                
        except Exception as e:
            log_message(f"Error during merge operation: {str(e)}", type="error")
            raise

    def merge_dataframe_to_table_with_protection(self,
        source_df: DataFrame,
        key_column: str | List[str],
        update_on_match: bool = True,
        overwrite_on_match: bool = False,
        partitioned_by: List[str] = ["y", "m", "d"],
        protected_column: Optional[str] = None,
        protected_value: Optional[Any] = None,
        update_watermark: bool = True
    ) -> None:
        """
        Merge a PySpark DataFrame into a Fabric lakehouse Delta table.
        
        Parameters:
        -----------
        source_df : DataFrame
            Source DataFrame to merge
        key_column : str | List[str]
            Column name to use as merge key
        update_on_match : bool
            Whether to update existing records when matched (default: True)
        overwrite_on_match : bool
            Whether to overwrite existing records when matched (default: False)
        partitioned_by : list, default=["y", "m", "d"]
            List of column names to partition the table by. Only columns that exist 
            in the DataFrame will be used for partitioning. Set to None to disable partitioning.
        protected_column : str | None, default=None
            Target column used to protect matched rows from being updated.
            If None, no row-level protection is applied.
        protected_value : Any | None, default=None
            Value that makes a matched target row protected when found in protected_column.
            Comparison is case-insensitive string match. Use None to protect NULL rows.
        update_watermark : bool, default=True
            Whether to update the watermark table with the latest timestamp from the saved data.
            Uses the watermark_ts_column for timestamp tracking.
            Ignored for SQL Databases, which never use watermark tables.
        """
        if self.backend == 'sql_database':
            return self.merge_to_sql_warehouse(
                source_df, key_column, update_on_match=update_on_match,
                overwrite_on_match=overwrite_on_match,
                protected_column=protected_column, protected_value=protected_value
            )
        if self.table_schema:
            self.ensure_lh_schema_exists()

        target_table_name = self.full_table_name
        
        # Validate and filter partition columns
        cols = set(source_df.columns)
        partitioned_by = [i for i in partitioned_by if i in cols] if partitioned_by else None
        
        try:      
            if self.table_is_empty_or_nonexistent():
                # If table doesn't exist, create it by saving the DataFrame
                log_message(f"Table {target_table_name} does not exist. Creating new table.")
                if partitioned_by:
                    source_df.write \
                        .partitionBy(partitioned_by) \
                        .format("delta") \
                        .mode("overwrite") \
                        .saveAsTable(target_table_name)
                else:
                    source_df.write \
                        .format("delta") \
                        .mode("overwrite") \
                        .saveAsTable(target_table_name)
                log_message(f"Table {target_table_name} created successfully.", type="success")
            
            elif overwrite_on_match:
                # Load the target  table
                target_table = spark.read.table(target_table_name)

                # Get existing records for the invoice headers we're processing
                if isinstance(key_column, str):
                    # Single column case
                    existing_keys = target_table.select(key_column).distinct().collect()
                    existing_keys_values = [row[key_column] for row in existing_keys]
                else:
                    # Multiple columns case
                    existing_keys = target_table.select(*key_column).distinct().collect()
                    existing_keys_values = [tuple(row[col] for col in key_column) for row in existing_keys]

                if existing_keys_values:
                    self._delete_records(key_column, existing_keys_values)
                    key_col_str = key_column if isinstance(key_column, str) else ', '.join(key_column)
                    log_message(f"Deleted existing records in {key_col_str}")

                # Insert all new records
                if partitioned_by:
                    source_df.write \
                        .partitionBy(partitioned_by) \
                        .format("delta") \
                        .mode("append") \
                        .option("mergeSchema", "true") \
                        .saveAsTable(target_table_name)
                else:
                    source_df.write \
                        .format("delta") \
                        .mode("append") \
                        .option("mergeSchema", "true") \
                        .saveAsTable(target_table_name)
            else:
                # Load the target Delta table
                target_table = DeltaTable.forName(spark, target_table_name)
                target_columns = set(spark.read.table(target_table_name).columns)

                # Build merge condition based on key_column type
                if isinstance(key_column, str):
                    # Single column case
                    merge_condition = f"target.{key_column} = source.{key_column}"
                else:
                    # Multiple columns case
                    conditions = [f"target.{col} = source.{col}" for col in key_column]
                    merge_condition = " AND ".join(conditions)

                # Build merge operation
                merge_builder = target_table.alias("target") \
                    .merge(
                        source_df.alias("source"),
                        merge_condition
                    )
                
                # Define what to do when matched
                if update_on_match:
                    # Preserve matched rows when target has protected column/value combinations.
                    if protected_column and protected_column not in target_columns:
                        raise ValueError(
                            f"Protected column '{protected_column}' not found in target table {target_table_name}."
                        )

                    if protected_column is not None and protected_value is not None:
                        escaped_value = str(protected_value).upper().replace("'", "''")
                        merge_builder = merge_builder.whenMatchedUpdateAll(
                            condition=f"NOT (upper(CAST(target.{protected_column} AS STRING)) = '{escaped_value}')"
                        )
                    elif protected_column is not None and protected_value is None:
                        merge_builder = merge_builder.whenMatchedUpdateAll(
                            condition=f"NOT (target.{protected_column} IS NULL)"
                        )
                    else:
                        # Keep legacy behavior when no protected criteria are provided.
                        merge_builder = merge_builder.whenMatchedUpdateAll()
                
                # Define what to do when not matched (insert all)
                merge_builder = merge_builder.whenNotMatchedInsertAll()
                
                # Execute the merge
                merge_builder.withSchemaEvolution().execute()
                
            log_message(f"Successfully merged DataFrame into {target_table_name}", type="success")
            if update_watermark:
                self._write_watermark(source_df)
                
        except Exception as e:
            log_message(f"Error during merge operation: {str(e)}", type="error")
            raise

    def merge_to_sql_warehouse(self, source_df: DataFrame, key_column: str | List[str] | None,
                               update_on_match: bool = True, delete_on_missmatch: bool = False, *,
                               overwrite_on_match=False, update_only=False,
                               protected_column=None, protected_value=None, replace_all=False) -> None:
        """Stage and merge data into a SQL Warehouse or Fabric SQL Database.

        Existing positional arguments retain their meaning. Keyword-only options
        support update-only merges, protected matched rows, keyed replacement,
        and full replacement (replace_all=True with key_column=None).
        delete_on_missmatch deletes target rows absent from the source.

        Target changes share one transaction; replacement preserves definitions.
        SQL Database source keys must be unique and non-null. Missing SQL Database
        targets are created separately unless update_only=True. Warehouse snapshot
        conflicts (3961) are retried twice. Staging cleanup is always attempted.
        Neither SQL backend uses watermark tables in this method.
        """
        if update_only and (not update_on_match or overwrite_on_match or replace_all or delete_on_missmatch):
            raise ValueError("update_only requires updates and cannot be combined with replacement or deletion.")
        if protected_column is not None and (overwrite_on_match or replace_all or delete_on_missmatch):
            raise ValueError("Replacement or deletion cannot bypass SQL row protection.")
        if delete_on_missmatch and (overwrite_on_match or replace_all):
            raise ValueError("delete_on_missmatch cannot be combined with replacement.")
        keys = [] if replace_all else ([key_column] if isinstance(key_column, str) else list(key_column or []))
        if not replace_all and (not keys or len(set(keys)) != len(keys) or any(name not in source_df.columns for name in keys)):
            raise ValueError("SQL merge requires distinct keys present in the source DataFrame.")
        is_database = self.backend == 'sql_database'
        if is_database:
            if not replace_all and not delete_on_missmatch and source_df.isEmpty():
                return
            existing = self._sql_exists()
            if update_only and not existing:
                return
            if protected_column is not None and existing and protected_column not in self.load_table().columns:
                raise ValueError(f"Protected column '{protected_column}' not found in target table.")
            self.ensure_lh_schema_exists()
        else:
            existing = True
        stage_name = f"stg_{uuid.uuid4().hex}"
        target = self._sql_table_name() if is_database else self.full_table_name
        stage = self._sql_table_name(stage_name) if is_database else f"{self.lh}.{self.table_schema}.{stage_name}"
        columns = ', '.join(self._sql_identifier(name) for name in source_df.columns)
        values = ', '.join(f"source.{self._sql_identifier(name)}" for name in source_df.columns)
        condition = ' AND '.join(f"target.{self._sql_identifier(name)} = source.{self._sql_identifier(name)}" for name in keys)
        update_columns = [name for name in source_df.columns if name not in keys]
        connection = None
        cursor = None
        try:
            self._sql_write(source_df, stage, mode='error' if is_database else 'overwrite')
            connection = self._sql_connection()
            cursor = connection.cursor()
            if is_database:
                cursor.execute('SET XACT_ABORT ON')
                if keys:
                    key_names = ', '.join(self._sql_identifier(name) for name in keys)
                    null_keys = ' OR '.join(f"{self._sql_identifier(name)} IS NULL" for name in keys)
                    cursor.execute(f"SELECT TOP (1) 1 FROM {stage} GROUP BY {key_names} HAVING COUNT_BIG(*) > 1 OR {null_keys}")
                    if cursor.fetchone() is not None:
                        raise ValueError("SQL merge source contains duplicate keys or NULL keys.")
                if not existing:
                    self._sql_write(source_df.limit(0), target, mode='error')
            max_retries = 0 if is_database else 2
            for attempt in range(max_retries + 1):
                try:
                    if replace_all or overwrite_on_match:
                        delete_condition = '1 = 1'
                        if overwrite_on_match:
                            match = ' AND '.join(f"{target}.{self._sql_identifier(name)} = source.{self._sql_identifier(name)}" for name in keys)
                            delete_condition = f"EXISTS (SELECT 1 FROM {stage} AS source WHERE {match})"
                        self.delete_from_sql_warehouse(delete_condition, cursor=cursor)
                        cursor.execute(f"INSERT INTO {target} ({columns}) SELECT {values} FROM {stage} AS source")
                    else:
                        lock_hint = ' WITH (HOLDLOCK)' if is_database else ''
                        statement = f"MERGE INTO {target}{lock_hint} AS target USING {stage} AS source ON {condition}"
                        parameters = []
                        if update_on_match and update_columns:
                            protection = ''
                            if protected_column is not None:
                                protected = f"target.{self._sql_identifier(protected_column)}"
                                protection = f" AND {protected} IS NOT NULL"
                                if protected_value is not None:
                                    protection = f" AND ({protected} IS NULL OR UPPER(CAST({protected} AS NVARCHAR(MAX))) <> ?)"
                                    parameters.append(str(protected_value).upper())
                            assignments = ', '.join(f"{self._sql_identifier(name)} = source.{self._sql_identifier(name)}" for name in update_columns)
                            statement += f" WHEN MATCHED{protection} THEN UPDATE SET {assignments}"
                        if delete_on_missmatch:
                            statement += ' WHEN NOT MATCHED BY SOURCE THEN DELETE'
                        if not update_only:
                            statement += f" WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"
                        if update_only and not update_columns:
                            connection.rollback()
                            return
                        cursor.execute(statement + ';', *parameters)
                    connection.commit()
                    break
                except Exception as error:
                    snapshot_conflict = '3961' in str(error) or 'snapshot isolation transaction failed' in str(error).lower()
                    if not snapshot_conflict or attempt == max_retries:
                        raise
                    connection.rollback()
                    log_message('Snapshot isolation conflict; retrying SQL merge in 3 seconds.', type='warning')
                    time.sleep(3)
            log_message(f"Successfully merged DataFrame into SQL table '{self.full_table_name}'", type='success')
        except Exception:
            if connection is not None:
                connection.rollback()
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if connection is not None:
                connection.close()
            try:
                self._sql_execute(f"DROP TABLE IF EXISTS {stage}")
            except Exception:
                log_message(f"Could not remove SQL staging table {stage}; manual cleanup may be required.", type='warning')

    def append_to_sql_warehouse(self, source_df: DataFrame) -> None:
        """
        Append a PySpark DataFrame into a SQL Warehouse or Fabric SQL Database.

        Unlike merge_to_sql_warehouse, this performs a plain INSERT with no staging
        table and no MERGE statement. Use for insert-only error logging where no
        comparison against existing warehouse rows is needed.

        Parameters:
        -----------
        source_df : DataFrame
            Source DataFrame to append

        Notes:
        ------
        Implements the same retry logic for snapshot isolation conflicts (SQL error
        3961) as merge_to_sql_warehouse for Warehouses. SQL Databases use the
        existing save_to_table append path without watermark access.
        """

        if self.backend == 'sql_database':
            self.save_to_table(source_df, mode='append')
            return
        max_retries = 2
        retry_delay = 3  # seconds

        for attempt in range(max_retries + 1):
            try:
                source_df.write.mode("append").synapsesql(self.full_table_name)
                log_message(f"Successfully appended DataFrame into SQL warehouse table '{self.full_table_name}'", type="success")
                break

            except Exception as e:
                # Check if this is a snapshot isolation error (3961); synapsesql surfaces it as a generic Spark exception
                is_snapshot_error = "3961" in str(e) or "snapshot isolation transaction failed" in str(e).lower()

                if is_snapshot_error and attempt < max_retries:
                    log_message(
                        f"Snapshot isolation conflict detected (attempt {attempt + 1}/{max_retries + 1}). "
                        f"Retrying in {retry_delay} seconds...",
                        type="warning"
                    )
                    time.sleep(retry_delay)
                    continue
                else:
                    log_message(f"Error during SQL warehouse append operation: {str(e)}", type="error")
                    raise

    def delete_from_sql_warehouse(self, condition: str, *, cursor=None) -> None:
        """Delete matching rows from a SQL Warehouse or Fabric SQL Database.

        With cursor supplied, join the caller's transaction without committing,
        retrying, or closing it. Otherwise own the transaction and retry warehouse
        snapshot conflicts twice. SQL Databases never access watermark tables.
        """
        if not condition or not condition.strip():
            raise ValueError("A non-empty delete condition is required.")

        target = self._sql_table_name() if self.backend == 'sql_database' else self.full_table_name
        delete_sql = f"DELETE FROM {target} WHERE {condition}"
        if cursor is not None:
            cursor.execute(delete_sql)
            return
        max_retries = 0 if self.backend == 'sql_database' else 2
        retry_delay = 3

        for attempt in range(max_retries + 1):
            try:
                self._sql_execute(delete_sql)
                log_message(
                    f"Successfully deleted matching rows from SQL warehouse table '{self.full_table_name}'",
                    type="success"
                )
                break

            except Exception as e:
                is_snapshot_error = "3961" in str(e) or "snapshot isolation transaction failed" in str(e).lower()

                if is_snapshot_error and attempt < max_retries:
                    log_message(
                        f"Snapshot isolation conflict detected (attempt {attempt + 1}/{max_retries + 1}). "
                        f"Retrying in {retry_delay} seconds...",
                        type="warning"
                    )
                    time.sleep(retry_delay)
                    continue

                log_message(f"Error deleting SQL warehouse rows: {str(e)}", type="error")
                raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Connect to SQL Warehouse 

# CELL ********************


def _get_sql_endpoint_connection_string(warehouse_name: str) -> str:
    """
    Retrieve SQL endpoint connection string for a given SQL warehouse name.
    
    Args:
        warehouse_name: Name of the SQL warehouse
    Returns:
        Connection string for the SQL endpoint
    """
    try:
        token = mssparkutils.credentials.getToken("https://api.fabric.microsoft.com")
        workspace_id = _get_current_workspace_id()
        # get warehouse id from api
        url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/warehouses"

        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }

        response = requests.get(url, headers=headers)
        response.raise_for_status()

        warehouses = response.json().get("value", [])

        warehouse_id = next(
                    (w["id"] for w in warehouses if w["displayName"] == warehouse_name),
                    None
                )

        fc = FabricRestClient()
        connection_str =  fc.get(path_or_url=f'v1/workspaces/{workspace_id}/warehouses/{warehouse_id }').json().get('properties').get('connectionString')
        log_message(f"Successfully retrieved connection string for warehouse '{warehouse_name}'", type="success")
        return connection_str

    except Exception as e:
        raise Exception(f"Error retrieving connection string for warehouse '{warehouse_name}': {e}")

def _get_sql_token_from_notebook_identity():
    # Uses the identity the notebook is running as (user in interactive, pipeline identity in pipeline run)
    token = mssparkutils.credentials.getToken("https://database.windows.net/")
    if not token:
        raise RuntimeError("Token acquisition returned empty token.")
    return token


def _connect_to_sql(server, database_name):
    """Connect to a SQL endpoint using the current notebook identity."""
    token = _get_sql_token_from_notebook_identity()
    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{server};"
        f"Database={database_name};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=60;"
    )
    return pyodbc.connect(conn_str, attrs_before={1256: token_struct}, autocommit=False)


def connect_to_warehouse(warehouse_name):
    """
    Connect to SQL warehouse using connection string and token from notebook identity.
    Args:
        warehouse_name: Name of the SQL warehouse
    Returns:
        pyodbc connection object
    """
    try:
        server = _get_sql_endpoint_connection_string(warehouse_name)
        conn = _connect_to_sql(f"{server},1433", warehouse_name)
        
        log_message(f"Successfully connected to warehouse '{warehouse_name}'", type="success")
        return conn

    except Exception as e:
        raise Exception(f"Error connecting to warehouse '{warehouse_name}': {e}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
