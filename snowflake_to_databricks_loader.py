# Databricks notebook source
# MAGIC %md
# MAGIC # Snowflake to Databricks Delta Lake Loader
# MAGIC
# MAGIC This notebook dynamically loads Snowflake tables into Databricks Unity Catalog using:
# MAGIC - **Snowpark** for table discovery and metadata
# MAGIC - **Cryptography** for secure PAT token handling
# MAGIC - **Spark** for efficient data loading
# MAGIC - **Delta Lake** for storage in Unity Catalog

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Install Required Packages

# COMMAND ----------

# DBTITLE 1,Install Dependencies
# Install Snowflake packages
%pip install snowflake-snowpark-python cryptography --quiet
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Import Libraries

# COMMAND ----------

# DBTITLE 1,Import Required Libraries
import json
import base64
from typing import List, Dict, Optional
from datetime import datetime

# Snowpark imports
from snowflake.snowpark import Session
from snowflake.snowpark.exceptions import SnowparkSQLException

# Cryptography for secure token handling
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2

# PySpark imports
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, current_timestamp, lit

# Databricks utilities
import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Configuration and Secure Token Management

# COMMAND ----------

# DBTITLE 1,Secure Token Handler Class
class SecureTokenHandler:
    """
    Handles encryption and decryption of PAT tokens using cryptography library.
    """

    def __init__(self, encryption_key: Optional[str] = None):
        """
        Initialize the secure token handler.

        Args:
            encryption_key: Base64-encoded Fernet key. If None, generates a new key.
        """
        if encryption_key:
            self.key = encryption_key.encode()
        else:
            # Generate a new Fernet key
            self.key = Fernet.generate_key()

        self.cipher_suite = Fernet(self.key)

    def encrypt_token(self, token: str) -> str:
        """
        Encrypt a PAT token.

        Args:
            token: Plain text PAT token

        Returns:
            Encrypted token as base64 string
        """
        encrypted_token = self.cipher_suite.encrypt(token.encode())
        return base64.urlsafe_b64encode(encrypted_token).decode()

    def decrypt_token(self, encrypted_token: str) -> str:
        """
        Decrypt an encrypted PAT token.

        Args:
            encrypted_token: Encrypted token as base64 string

        Returns:
            Plain text PAT token
        """
        decoded_token = base64.urlsafe_b64decode(encrypted_token.encode())
        decrypted_token = self.cipher_suite.decrypt(decoded_token)
        return decrypted_token.decode()

    def get_key(self) -> str:
        """Get the encryption key for storage."""
        return self.key.decode()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Snowflake Connection Configuration

# COMMAND ----------

# DBTITLE 1,Configure Snowflake Connection Parameters
class SnowflakeConfig:
    """Configuration for Snowflake connection."""

    def __init__(
        self,
        account: str,
        user: str,
        encrypted_token: str,
        warehouse: str,
        database: str,
        schema: str,
        role: Optional[str] = None,
        encryption_key: Optional[str] = None
    ):
        """
        Initialize Snowflake configuration.

        Args:
            account: Snowflake account identifier (e.g., 'xy12345.us-east-1')
            user: Snowflake username
            encrypted_token: Encrypted PAT token
            warehouse: Snowflake warehouse name
            database: Snowflake database name
            schema: Snowflake schema name
            role: Snowflake role (optional)
            encryption_key: Encryption key for token decryption
        """
        self.account = account
        self.user = user
        self.encrypted_token = encrypted_token
        self.warehouse = warehouse
        self.database = database
        self.schema = schema
        self.role = role
        self.encryption_key = encryption_key

    def to_connection_params(self, token_handler: SecureTokenHandler) -> Dict:
        """
        Convert configuration to Snowpark connection parameters.

        Args:
            token_handler: SecureTokenHandler instance for token decryption

        Returns:
            Dictionary of connection parameters
        """
        decrypted_token = token_handler.decrypt_token(self.encrypted_token)

        params = {
            "account": self.account,
            "user": self.user,
            "authenticator": "oauth",
            "token": decrypted_token,
            "warehouse": self.warehouse,
            "database": self.database,
            "schema": self.schema,
        }

        if self.role:
            params["role"] = self.role

        return params

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Snowflake Table Discovery using Snowpark

# COMMAND ----------

# DBTITLE 1,Snowflake Table Discovery Class
class SnowflakeTableDiscovery:
    """
    Discovers and manages Snowflake table metadata using Snowpark.
    """

    def __init__(self, snowpark_session: Session):
        """
        Initialize table discovery.

        Args:
            snowpark_session: Active Snowpark session
        """
        self.session = snowpark_session

    def list_databases(self) -> List[str]:
        """
        List all accessible databases.

        Returns:
            List of database names
        """
        try:
            result = self.session.sql("SHOW DATABASES").collect()
            return [row["name"] for row in result]
        except SnowparkSQLException as e:
            print(f"Error listing databases: {e}")
            return []

    def list_schemas(self, database: str) -> List[str]:
        """
        List all schemas in a database.

        Args:
            database: Database name

        Returns:
            List of schema names
        """
        try:
            result = self.session.sql(f"SHOW SCHEMAS IN DATABASE {database}").collect()
            return [row["name"] for row in result]
        except SnowparkSQLException as e:
            print(f"Error listing schemas in {database}: {e}")
            return []

    def list_tables(self, database: str, schema: str) -> List[Dict]:
        """
        List all tables in a schema with metadata.

        Args:
            database: Database name
            schema: Schema name

        Returns:
            List of dictionaries containing table metadata
        """
        try:
            # Use SHOW TABLES to get basic info
            self.session.sql(f"USE DATABASE {database}").collect()
            self.session.sql(f"USE SCHEMA {schema}").collect()

            tables_result = self.session.sql("SHOW TABLES").collect()

            tables = []
            for row in tables_result:
                table_info = {
                    "database": row["database_name"],
                    "schema": row["schema_name"],
                    "name": row["name"],
                    "kind": row["kind"],  # TABLE or VIEW
                    "rows": row.get("rows", 0),
                    "bytes": row.get("bytes", 0),
                    "created_on": str(row.get("created_on", "")),
                }
                tables.append(table_info)

            return tables
        except SnowparkSQLException as e:
            print(f"Error listing tables in {database}.{schema}: {e}")
            return []

    def get_table_columns(self, database: str, schema: str, table: str) -> List[Dict]:
        """
        Get column metadata for a table.

        Args:
            database: Database name
            schema: Schema name
            table: Table name

        Returns:
            List of dictionaries containing column metadata
        """
        try:
            query = f"""
                SELECT
                    COLUMN_NAME,
                    DATA_TYPE,
                    IS_NULLABLE,
                    COLUMN_DEFAULT,
                    CHARACTER_MAXIMUM_LENGTH,
                    NUMERIC_PRECISION,
                    NUMERIC_SCALE
                FROM {database}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = '{schema}'
                AND TABLE_NAME = '{table}'
                ORDER BY ORDINAL_POSITION
            """

            result = self.session.sql(query).collect()

            columns = []
            for row in result:
                col_info = {
                    "name": row["COLUMN_NAME"],
                    "type": row["DATA_TYPE"],
                    "nullable": row["IS_NULLABLE"] == "YES",
                    "default": row["COLUMN_DEFAULT"],
                    "max_length": row["CHARACTER_MAXIMUM_LENGTH"],
                    "precision": row["NUMERIC_PRECISION"],
                    "scale": row["NUMERIC_SCALE"],
                }
                columns.append(col_info)

            return columns
        except SnowparkSQLException as e:
            print(f"Error getting columns for {database}.{schema}.{table}: {e}")
            return []

    def discover_all_tables(
        self,
        database: Optional[str] = None,
        schema_pattern: Optional[str] = None
    ) -> List[Dict]:
        """
        Discover all tables across databases and schemas.

        Args:
            database: Specific database to scan (None for all accessible)
            schema_pattern: Schema name pattern (None for all)

        Returns:
            List of all discovered tables with metadata
        """
        all_tables = []

        # Get databases to scan
        if database:
            databases = [database]
        else:
            databases = self.list_databases()
            print(f"Found {len(databases)} databases to scan")

        # Scan each database
        for db in databases:
            print(f"\nScanning database: {db}")
            schemas = self.list_schemas(db)

            for schema in schemas:
                if schema_pattern and schema_pattern not in schema:
                    continue

                print(f"  Scanning schema: {db}.{schema}")
                tables = self.list_tables(db, schema)

                for table in tables:
                    table["full_name"] = f"{db}.{schema}.{table['name']}"
                    all_tables.append(table)
                    print(f"    Found table: {table['full_name']} ({table['rows']} rows)")

        print(f"\nTotal tables discovered: {len(all_tables)}")
        return all_tables

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data Loader using Spark Connector

# COMMAND ----------

# DBTITLE 1,Snowflake to Databricks Delta Loader
class SnowflakeToDeltaLoader:
    """
    Loads data from Snowflake to Databricks Delta tables using Spark.
    """

    def __init__(
        self,
        spark: SparkSession,
        snowflake_config: SnowflakeConfig,
        target_catalog: str,
        target_schema: str,
        token_handler: SecureTokenHandler
    ):
        """
        Initialize the loader.

        Args:
            spark: SparkSession
            snowflake_config: Snowflake configuration
            target_catalog: Target Unity Catalog name
            target_schema: Target schema name
            token_handler: Token handler for decryption
        """
        self.spark = spark
        self.snowflake_config = snowflake_config
        self.target_catalog = target_catalog
        self.target_schema = target_schema
        self.token_handler = token_handler

        # Get decrypted token
        self.decrypted_token = token_handler.decrypt_token(
            snowflake_config.encrypted_token
        )

    def _get_snowflake_options(self) -> Dict[str, str]:
        """
        Get Snowflake Spark connector options.

        Returns:
            Dictionary of connector options
        """
        return {
            "sfUrl": f"{self.snowflake_config.account}.snowflakecomputing.com",
            "sfUser": self.snowflake_config.user,
            "sfPassword": self.decrypted_token,  # Use token as password
            "sfDatabase": self.snowflake_config.database,
            "sfSchema": self.snowflake_config.schema,
            "sfWarehouse": self.snowflake_config.warehouse,
            "sfRole": self.snowflake_config.role or "PUBLIC",
        }

    def load_table_to_delta(
        self,
        source_table_full_name: str,
        target_table_name: Optional[str] = None,
        mode: str = "overwrite",
        partition_columns: Optional[List[str]] = None,
        add_metadata: bool = True
    ) -> bool:
        """
        Load a Snowflake table to Delta Lake.

        Args:
            source_table_full_name: Full Snowflake table name (database.schema.table)
            target_table_name: Target table name (if None, uses source table name)
            mode: Write mode ('overwrite', 'append', 'merge')
            partition_columns: Columns to partition by
            add_metadata: Whether to add load metadata columns

        Returns:
            True if successful, False otherwise
        """
        try:
            print(f"\nLoading table: {source_table_full_name}")

            # Parse source table name
            parts = source_table_full_name.split(".")
            if len(parts) != 3:
                print(f"Invalid table name format: {source_table_full_name}")
                return False

            source_db, source_schema, source_table = parts

            # Determine target table name
            if not target_table_name:
                target_table_name = source_table.lower()

            target_full_name = f"{self.target_catalog}.{self.target_schema}.{target_table_name}"

            # Load data from Snowflake using Spark connector
            print(f"  Reading from Snowflake...")
            df = (
                self.spark.read
                .format("snowflake")
                .options(**self._get_snowflake_options())
                .option("dbtable", f"{source_db}.{source_schema}.{source_table}")
                .load()
            )

            # Add metadata columns if requested
            if add_metadata:
                df = df.withColumn("_loaded_at", current_timestamp())
                df = df.withColumn("_source_system", lit("snowflake"))
                df = df.withColumn("_source_table", lit(source_table_full_name))

            print(f"  Loaded {df.count()} rows")

            # Write to Delta Lake
            print(f"  Writing to Delta Lake: {target_full_name}")
            writer = df.write.format("delta").mode(mode)

            if partition_columns:
                writer = writer.partitionBy(*partition_columns)

            writer.saveAsTable(target_full_name)

            print(f"  ✓ Successfully loaded to {target_full_name}")
            return True

        except Exception as e:
            print(f"  ✗ Error loading {source_table_full_name}: {str(e)}")
            return False

    def load_tables_batch(
        self,
        tables: List[Dict],
        mode: str = "overwrite",
        skip_on_error: bool = True
    ) -> Dict[str, any]:
        """
        Load multiple tables in batch.

        Args:
            tables: List of table metadata dictionaries
            mode: Write mode for all tables
            skip_on_error: Continue on error if True

        Returns:
            Dictionary with success/failure statistics
        """
        results = {
            "total": len(tables),
            "successful": 0,
            "failed": 0,
            "errors": []
        }

        print(f"\nStarting batch load of {len(tables)} tables...")
        print("=" * 80)

        for i, table in enumerate(tables, 1):
            print(f"\n[{i}/{len(tables)}] Processing: {table['full_name']}")

            try:
                success = self.load_table_to_delta(
                    source_table_full_name=table['full_name'],
                    mode=mode
                )

                if success:
                    results["successful"] += 1
                else:
                    results["failed"] += 1
                    results["errors"].append({
                        "table": table['full_name'],
                        "error": "Load failed"
                    })

            except Exception as e:
                results["failed"] += 1
                results["errors"].append({
                    "table": table['full_name'],
                    "error": str(e)
                })

                if not skip_on_error:
                    raise

        print("\n" + "=" * 80)
        print(f"Batch load complete!")
        print(f"  Total: {results['total']}")
        print(f"  Successful: {results['successful']}")
        print(f"  Failed: {results['failed']}")

        return results

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Unity Catalog Management

# COMMAND ----------

# DBTITLE 1,Unity Catalog Helper
class UnityCatalogManager:
    """
    Manages Unity Catalog resources.
    """

    def __init__(self, spark: SparkSession):
        """
        Initialize Unity Catalog manager.

        Args:
            spark: SparkSession
        """
        self.spark = spark

    def create_catalog(self, catalog_name: str, comment: Optional[str] = None) -> bool:
        """
        Create a Unity Catalog if it doesn't exist.

        Args:
            catalog_name: Catalog name
            comment: Optional comment

        Returns:
            True if successful
        """
        try:
            comment_clause = f"COMMENT '{comment}'" if comment else ""
            self.spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog_name} {comment_clause}")
            print(f"✓ Catalog '{catalog_name}' ready")
            return True
        except Exception as e:
            print(f"✗ Error creating catalog '{catalog_name}': {e}")
            return False

    def create_schema(
        self,
        catalog_name: str,
        schema_name: str,
        comment: Optional[str] = None
    ) -> bool:
        """
        Create a schema in Unity Catalog if it doesn't exist.

        Args:
            catalog_name: Catalog name
            schema_name: Schema name
            comment: Optional comment

        Returns:
            True if successful
        """
        try:
            comment_clause = f"COMMENT '{comment}'" if comment else ""
            self.spark.sql(
                f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{schema_name} {comment_clause}"
            )
            print(f"✓ Schema '{catalog_name}.{schema_name}' ready")
            return True
        except Exception as e:
            print(f"✗ Error creating schema '{catalog_name}.{schema_name}': {e}")
            return False

    def list_tables(self, catalog_name: str, schema_name: str) -> List[str]:
        """
        List all tables in a schema.

        Args:
            catalog_name: Catalog name
            schema_name: Schema name

        Returns:
            List of table names
        """
        try:
            result = self.spark.sql(
                f"SHOW TABLES IN {catalog_name}.{schema_name}"
            ).collect()
            return [row.tableName for row in result]
        except Exception as e:
            print(f"Error listing tables: {e}")
            return []

    def get_table_info(self, catalog_name: str, schema_name: str, table_name: str) -> Optional[Dict]:
        """
        Get detailed information about a table.

        Args:
            catalog_name: Catalog name
            schema_name: Schema name
            table_name: Table name

        Returns:
            Dictionary with table information
        """
        try:
            full_name = f"{catalog_name}.{schema_name}.{table_name}"

            # Get row count
            count = self.spark.sql(f"SELECT COUNT(*) as cnt FROM {full_name}").collect()[0].cnt

            # Get table details
            details = self.spark.sql(f"DESCRIBE DETAIL {full_name}").collect()[0]

            return {
                "name": table_name,
                "full_name": full_name,
                "row_count": count,
                "format": details.format,
                "location": details.location,
                "created_at": str(details.createdAt),
                "last_modified": str(details.lastModified),
                "size_bytes": details.sizeInBytes if hasattr(details, 'sizeInBytes') else None
            }
        except Exception as e:
            print(f"Error getting table info: {e}")
            return None

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Main Orchestration

# COMMAND ----------

# DBTITLE 1,Main Configuration - UPDATE THESE VALUES
# ============================================================================
# CONFIGURATION SECTION - UPDATE THESE VALUES
# ============================================================================

# Snowflake Configuration
SNOWFLAKE_ACCOUNT = "your_account.region"  # e.g., "xy12345.us-east-1"
SNOWFLAKE_USER = "your_username"
SNOWFLAKE_WAREHOUSE = "your_warehouse"
SNOWFLAKE_DATABASE = "your_database"  # Database to scan
SNOWFLAKE_SCHEMA = "your_schema"      # Schema to scan
SNOWFLAKE_ROLE = "your_role"          # Optional

# PAT Token (will be encrypted)
# For first run, set your plain token here, then save the encrypted version
SNOWFLAKE_PAT_TOKEN = "your_pat_token_here"

# Unity Catalog Configuration
TARGET_CATALOG = "snowflake_data"     # Your Unity Catalog name
TARGET_SCHEMA = "imported_tables"     # Your schema name

# Optional: Encryption key (leave None to generate new)
# Save this key securely for future runs
ENCRYPTION_KEY = None  # Or your saved key: "your_base64_key_here"

# Load Configuration
LOAD_MODE = "overwrite"  # "overwrite" or "append"
ADD_METADATA_COLUMNS = True  # Add _loaded_at, _source_system, _source_table
SKIP_ON_ERROR = True  # Continue loading other tables if one fails

# Discovery Configuration
DISCOVER_ALL_DATABASES = False  # If True, scans all accessible databases
SCHEMA_PATTERN = None  # Optional: filter schemas by pattern

# ============================================================================

# COMMAND ----------

# DBTITLE 1,Initialize Token Encryption
# Initialize secure token handler
token_handler = SecureTokenHandler(encryption_key=ENCRYPTION_KEY)

# If this is first run, encrypt your token
if ENCRYPTION_KEY is None:
    print("Generating new encryption key...")
    encryption_key = token_handler.get_key()
    print(f"SAVE THIS ENCRYPTION KEY SECURELY:")
    print(f"ENCRYPTION_KEY = '{encryption_key}'")
    print("\n")

# Encrypt the PAT token
encrypted_token = token_handler.encrypt_token(SNOWFLAKE_PAT_TOKEN)
print("Token encrypted successfully")
print(f"Encrypted token: {encrypted_token[:50]}...")  # Show first 50 chars

# Clear the plain token from memory (for security)
SNOWFLAKE_PAT_TOKEN = None

# COMMAND ----------

# DBTITLE 1,Create Snowflake Configuration
# Create Snowflake configuration with encrypted token
snowflake_config = SnowflakeConfig(
    account=SNOWFLAKE_ACCOUNT,
    user=SNOWFLAKE_USER,
    encrypted_token=encrypted_token,
    warehouse=SNOWFLAKE_WAREHOUSE,
    database=SNOWFLAKE_DATABASE,
    schema=SNOWFLAKE_SCHEMA,
    role=SNOWFLAKE_ROLE,
    encryption_key=token_handler.get_key()
)

print("Snowflake configuration created")

# COMMAND ----------

# DBTITLE 1,Create Snowpark Session
# Create Snowpark session for table discovery
print("Creating Snowpark session...")

connection_params = snowflake_config.to_connection_params(token_handler)
snowpark_session = Session.builder.configs(connection_params).create()

print(f"✓ Connected to Snowflake account: {SNOWFLAKE_ACCOUNT}")
print(f"✓ Using warehouse: {SNOWFLAKE_WAREHOUSE}")
print(f"✓ Current database: {snowpark_session.get_current_database()}")
print(f"✓ Current schema: {snowpark_session.get_current_schema()}")

# COMMAND ----------

# DBTITLE 1,Discover Snowflake Tables
# Initialize table discovery
discovery = SnowflakeTableDiscovery(snowpark_session)

# Discover tables
print("\n" + "=" * 80)
print("DISCOVERING SNOWFLAKE TABLES")
print("=" * 80)

if DISCOVER_ALL_DATABASES:
    discovered_tables = discovery.discover_all_tables(
        database=None,
        schema_pattern=SCHEMA_PATTERN
    )
else:
    discovered_tables = discovery.discover_all_tables(
        database=SNOWFLAKE_DATABASE,
        schema_pattern=SCHEMA_PATTERN
    )

print(f"\n✓ Discovery complete: {len(discovered_tables)} tables found")

# Display discovered tables
if discovered_tables:
    print("\nDiscovered tables:")
    for i, table in enumerate(discovered_tables, 1):
        print(f"  {i}. {table['full_name']} ({table['rows']:,} rows, {table['kind']})")

# COMMAND ----------

# DBTITLE 1,Setup Unity Catalog
# Initialize Unity Catalog manager
uc_manager = UnityCatalogManager(spark)

print("\n" + "=" * 80)
print("SETTING UP UNITY CATALOG")
print("=" * 80)

# Create catalog and schema
uc_manager.create_catalog(
    TARGET_CATALOG,
    comment="Snowflake data imported via automated loader"
)

uc_manager.create_schema(
    TARGET_CATALOG,
    TARGET_SCHEMA,
    comment=f"Tables imported from Snowflake on {datetime.now().strftime('%Y-%m-%d')}"
)

print(f"\n✓ Target location: {TARGET_CATALOG}.{TARGET_SCHEMA}")

# COMMAND ----------

# DBTITLE 1,Load Tables to Delta Lake
# Initialize loader
loader = SnowflakeToDeltaLoader(
    spark=spark,
    snowflake_config=snowflake_config,
    target_catalog=TARGET_CATALOG,
    target_schema=TARGET_SCHEMA,
    token_handler=token_handler
)

print("\n" + "=" * 80)
print("LOADING TABLES TO DELTA LAKE")
print("=" * 80)

# Load all discovered tables
if discovered_tables:
    results = loader.load_tables_batch(
        tables=discovered_tables,
        mode=LOAD_MODE,
        skip_on_error=SKIP_ON_ERROR
    )

    # Display results
    print("\n" + "=" * 80)
    print("LOAD SUMMARY")
    print("=" * 80)
    print(f"Total tables processed: {results['total']}")
    print(f"Successfully loaded: {results['successful']}")
    print(f"Failed: {results['failed']}")

    if results['errors']:
        print("\nErrors encountered:")
        for error in results['errors']:
            print(f"  - {error['table']}: {error['error']}")
else:
    print("No tables found to load")

# COMMAND ----------

# DBTITLE 1,Verify Loaded Tables
print("\n" + "=" * 80)
print("VERIFYING LOADED TABLES")
print("=" * 80)

# List loaded tables
loaded_tables = uc_manager.list_tables(TARGET_CATALOG, TARGET_SCHEMA)
print(f"\nTables in {TARGET_CATALOG}.{TARGET_SCHEMA}:")

for table_name in loaded_tables:
    table_info = uc_manager.get_table_info(TARGET_CATALOG, TARGET_SCHEMA, table_name)
    if table_info:
        print(f"\n  ✓ {table_info['name']}")
        print(f"    - Rows: {table_info['row_count']:,}")
        print(f"    - Format: {table_info['format']}")
        print(f"    - Location: {table_info['location']}")
        print(f"    - Last Modified: {table_info['last_modified']}")

# COMMAND ----------

# DBTITLE 1,Example: Query a Loaded Table
# Example of querying one of the loaded tables
if loaded_tables:
    example_table = loaded_tables[0]
    full_name = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{example_table}"

    print(f"\nExample query from {full_name}:")
    print("-" * 80)

    df = spark.sql(f"SELECT * FROM {full_name} LIMIT 5")
    display(df)

# COMMAND ----------

# DBTITLE 1,Cleanup Snowpark Session
# Close Snowpark session
snowpark_session.close()
print("\n✓ Snowpark session closed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Utility Functions for Ad-hoc Operations

# COMMAND ----------

# DBTITLE 1,Load Single Table Function
def load_single_table(
    source_database: str,
    source_schema: str,
    source_table: str,
    target_table_name: Optional[str] = None,
    mode: str = "overwrite"
):
    """
    Load a single table from Snowflake to Delta Lake.

    Args:
        source_database: Snowflake database name
        source_schema: Snowflake schema name
        source_table: Snowflake table name
        target_table_name: Target table name (optional)
        mode: Write mode ('overwrite' or 'append')
    """
    loader = SnowflakeToDeltaLoader(
        spark=spark,
        snowflake_config=snowflake_config,
        target_catalog=TARGET_CATALOG,
        target_schema=TARGET_SCHEMA,
        token_handler=token_handler
    )

    source_full_name = f"{source_database}.{source_schema}.{source_table}"
    success = loader.load_table_to_delta(
        source_table_full_name=source_full_name,
        target_table_name=target_table_name,
        mode=mode
    )

    return success

# COMMAND ----------

# DBTITLE 1,Refresh All Tables Function
def refresh_all_tables(mode: str = "overwrite"):
    """
    Refresh all tables that were previously loaded.

    Args:
        mode: Write mode ('overwrite' or 'append')
    """
    # Reconnect to Snowpark
    connection_params = snowflake_config.to_connection_params(token_handler)
    session = Session.builder.configs(connection_params).create()

    # Discover tables
    discovery = SnowflakeTableDiscovery(session)
    tables = discovery.discover_all_tables(
        database=SNOWFLAKE_DATABASE,
        schema_pattern=SCHEMA_PATTERN
    )

    # Load tables
    loader = SnowflakeToDeltaLoader(
        spark=spark,
        snowflake_config=snowflake_config,
        target_catalog=TARGET_CATALOG,
        target_schema=TARGET_SCHEMA,
        token_handler=token_handler
    )

    results = loader.load_tables_batch(tables=tables, mode=mode, skip_on_error=True)

    # Cleanup
    session.close()

    return results

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Usage Examples and Documentation

# COMMAND ----------

# MAGIC %md
# MAGIC ### How to Use This Notebook
# MAGIC
# MAGIC #### Initial Setup:
# MAGIC 1. **Update Configuration** (Cell 8.1):
# MAGIC    - Set your Snowflake account, user, warehouse, database, schema
# MAGIC    - Set your PAT token
# MAGIC    - Set target Unity Catalog and schema names
# MAGIC
# MAGIC 2. **Run Cells 8.2-8.3**:
# MAGIC    - Save the generated encryption key
# MAGIC    - Update ENCRYPTION_KEY in Cell 8.1 with the saved key
# MAGIC
# MAGIC 3. **Run All Cells**:
# MAGIC    - Discovers all tables in your Snowflake database/schema
# MAGIC    - Creates Unity Catalog and schema
# MAGIC    - Loads all tables as Delta tables
# MAGIC
# MAGIC #### Result:
# MAGIC - Tables are stored at: `{TARGET_CATALOG}.{TARGET_SCHEMA}.{table_name}`
# MAGIC - Example: `snowflake_data.imported_tables.customers`
# MAGIC - Each table includes metadata columns:
# MAGIC   - `_loaded_at`: Timestamp of load
# MAGIC   - `_source_system`: Always "snowflake"
# MAGIC   - `_source_table`: Full source table name
# MAGIC
# MAGIC #### Ad-hoc Operations:
# MAGIC ```python
# MAGIC # Load a single table
# MAGIC load_single_table("MY_DB", "MY_SCHEMA", "MY_TABLE")
# MAGIC
# MAGIC # Refresh all tables
# MAGIC refresh_all_tables(mode="overwrite")
# MAGIC ```
# MAGIC
# MAGIC #### Security Notes:
# MAGIC - PAT tokens are encrypted using Fernet symmetric encryption
# MAGIC - Encryption key should be stored securely (e.g., Databricks Secrets)
# MAGIC - Never commit plain tokens to version control
# MAGIC - Use Databricks Secret Scopes in production:
# MAGIC   ```python
# MAGIC   SNOWFLAKE_PAT_TOKEN = dbutils.secrets.get("snowflake", "pat_token")
# MAGIC   ENCRYPTION_KEY = dbutils.secrets.get("snowflake", "encryption_key")
# MAGIC   ```
