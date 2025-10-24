# Snowflake to Databricks Delta Lake Loader

## Overview

A production-ready Databricks notebook package that dynamically loads Snowflake tables into Databricks Delta Lake using Unity Catalog. This solution leverages the Snowflake Snowpark package, cryptography for secure authentication, and Databricks Spark engine for efficient data processing.

## Features

- **Secure Authentication**: Uses cryptography library to encrypt/decrypt PAT tokens
- **Snowpark Integration**: Leverages Snowflake Snowpark for table discovery and metadata
- **Dynamic Table Discovery**: Automatically finds all tables in specified Snowflake databases/schemas
- **Spark-based Loading**: Uses Snowflake Spark connector for efficient data transfer
- **Unity Catalog Support**: Stores tables in Unity Catalog with full metadata
- **Delta Lake Format**: All tables stored as Delta tables for ACID transactions
- **Metadata Tracking**: Adds load timestamp and source tracking columns
- **Batch Processing**: Loads multiple tables with error handling and retry logic

## Architecture

```
Snowflake (Source)                    Databricks (Target)
==================                    ===================

1. Discovery Phase:
   [Snowpark Session]
         |
         v
   [SHOW TABLES]
   [INFORMATION_SCHEMA]
         |
         v
   [Table Metadata]

2. Loading Phase:
   [Snowflake Tables]
         |
         v
   [Spark Connector]
         |
         v
   [PySpark DataFrames]
         |
         v
   [Delta Lake Writer]
         |
         v
   [Unity Catalog]
     catalog.schema.table1
     catalog.schema.table2
     ...
```

## Prerequisites

### Snowflake Requirements

1. **Snowflake Account**: Active Snowflake account with access credentials
2. **PAT Token**: Personal Access Token with appropriate permissions
3. **Warehouse**: Running warehouse for query execution
4. **Permissions**: User must have:
   - USAGE on database and schema
   - SELECT on tables to be loaded
   - OPERATE on warehouse

### Databricks Requirements

1. **Databricks Runtime**: DBR 11.3 LTS or higher
2. **Unity Catalog**: Enabled and configured
3. **Snowflake Connector**: Will be installed automatically
4. **Permissions**: User must have:
   - CREATE CATALOG (or use existing catalog)
   - CREATE SCHEMA in target catalog
   - CREATE TABLE in target schema

## Installation

### Step 1: Upload Notebook to Databricks

1. Open your Databricks workspace
2. Navigate to Workspace > Users > [Your Name]
3. Click Import
4. Select the `snowflake_to_databricks_loader.py` file
5. The notebook will be imported and ready to use

### Step 2: Create Databricks Secrets (Recommended for Production)

```bash
# Create secret scope
databricks secrets create-scope --scope snowflake

# Add secrets
databricks secrets put --scope snowflake --key pat_token
databricks secrets put --scope snowflake --key encryption_key
databricks secrets put --scope snowflake --key account
databricks secrets put --scope snowflake --key user
databricks secrets put --scope snowflake --key warehouse
```

### Step 3: Configure the Notebook

Open the notebook and update Cell 8.1 with your configuration:

```python
# Snowflake Configuration
SNOWFLAKE_ACCOUNT = "xy12345.us-east-1"  # Your Snowflake account
SNOWFLAKE_USER = "your_username"
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
SNOWFLAKE_DATABASE = "PRODUCTION_DB"
SNOWFLAKE_SCHEMA = "PUBLIC"
SNOWFLAKE_ROLE = "DATA_LOADER"

# PAT Token - Use secrets in production
SNOWFLAKE_PAT_TOKEN = dbutils.secrets.get("snowflake", "pat_token")

# Unity Catalog Configuration
TARGET_CATALOG = "snowflake_data"
TARGET_SCHEMA = "imported_tables"

# Use saved encryption key in production
ENCRYPTION_KEY = dbutils.secrets.get("snowflake", "encryption_key")
```

## Usage

### Basic Usage: Load All Tables

1. **Run the entire notebook** (Run All)
2. The notebook will:
   - Encrypt your PAT token
   - Connect to Snowflake using Snowpark
   - Discover all tables in the specified database/schema
   - Create Unity Catalog and schema if needed
   - Load all tables to Delta Lake
   - Verify the loaded data

### Advanced Usage

#### Load a Single Table

```python
# Run this in a new cell
load_single_table(
    source_database="PRODUCTION_DB",
    source_schema="PUBLIC",
    source_table="CUSTOMERS",
    target_table_name="customers",  # Optional, defaults to source name
    mode="overwrite"  # or "append"
)
```

#### Refresh All Tables

```python
# Run this in a new cell
results = refresh_all_tables(mode="overwrite")
print(f"Loaded {results['successful']} tables successfully")
```

#### Load Specific Tables Only

```python
# Modify Cell 8.5 to filter tables
discovered_tables = discovery.discover_all_tables(
    database=SNOWFLAKE_DATABASE,
    schema_pattern=SCHEMA_PATTERN
)

# Filter to specific tables
tables_to_load = [
    t for t in discovered_tables
    if t['name'] in ['CUSTOMERS', 'ORDERS', 'PRODUCTS']
]

# Load filtered tables
results = loader.load_tables_batch(tables=tables_to_load, mode=LOAD_MODE)
```

#### Discover Tables Across Multiple Databases

```python
# Set in Cell 8.1
DISCOVER_ALL_DATABASES = True
SCHEMA_PATTERN = "PUBLIC"  # Optional filter
```

## Output Structure

### Unity Catalog Hierarchy

```
{TARGET_CATALOG}
└── {TARGET_SCHEMA}
    ├── table1
    ├── table2
    ├── table3
    └── ...
```

Example with default configuration:
```
snowflake_data
└── imported_tables
    ├── customers
    ├── orders
    ├── products
    └── transactions
```

### Table Structure

Each loaded table includes:

**Original Columns**: All columns from source Snowflake table

**Metadata Columns** (if ADD_METADATA_COLUMNS = True):
- `_loaded_at` (TIMESTAMP): When the data was loaded
- `_source_system` (STRING): Always "snowflake"
- `_source_table` (STRING): Full source table name (database.schema.table)

### Example Query

```sql
SELECT *
FROM snowflake_data.imported_tables.customers
WHERE _loaded_at >= current_date()
LIMIT 10;
```

## Configuration Options

### Cell 8.1: Main Configuration

| Parameter | Description | Default | Required |
|-----------|-------------|---------|----------|
| SNOWFLAKE_ACCOUNT | Snowflake account identifier | - | Yes |
| SNOWFLAKE_USER | Snowflake username | - | Yes |
| SNOWFLAKE_WAREHOUSE | Warehouse name | - | Yes |
| SNOWFLAKE_DATABASE | Source database | - | Yes |
| SNOWFLAKE_SCHEMA | Source schema | - | Yes |
| SNOWFLAKE_ROLE | Snowflake role | "PUBLIC" | No |
| SNOWFLAKE_PAT_TOKEN | Personal access token | - | Yes |
| TARGET_CATALOG | Unity Catalog name | "snowflake_data" | Yes |
| TARGET_SCHEMA | Schema name | "imported_tables" | Yes |
| ENCRYPTION_KEY | Fernet encryption key | None (generated) | No |
| LOAD_MODE | Write mode | "overwrite" | No |
| ADD_METADATA_COLUMNS | Add metadata columns | True | No |
| SKIP_ON_ERROR | Continue on errors | True | No |
| DISCOVER_ALL_DATABASES | Scan all databases | False | No |
| SCHEMA_PATTERN | Schema filter pattern | None | No |

### Load Modes

- **overwrite**: Replaces existing table data (default)
- **append**: Adds new data to existing table
- **merge**: Not implemented (use Delta merge separately)

## Security Best Practices

### 1. Token Storage

**Development/Testing**:
```python
SNOWFLAKE_PAT_TOKEN = "your_token_here"
```

**Production**:
```python
SNOWFLAKE_PAT_TOKEN = dbutils.secrets.get("snowflake", "pat_token")
```

### 2. Encryption Key Management

**First Run** (generates new key):
```python
ENCRYPTION_KEY = None
```

Save the output key, then update:
```python
ENCRYPTION_KEY = "your_saved_key_here"
```

**Production** (use secrets):
```python
ENCRYPTION_KEY = dbutils.secrets.get("snowflake", "encryption_key")
```

### 3. Token Encryption Flow

```
Plain Token
    |
    v
[Fernet Encryption]
    |
    v
Encrypted Token (stored in config)
    |
    v
[Fernet Decryption] (during connection)
    |
    v
Plain Token (used for authentication)
    |
    v
(Cleared from memory after use)
```

### 4. Additional Security Measures

- Never commit plain tokens to version control
- Use Databricks Secret Scopes for all sensitive data
- Rotate PAT tokens regularly
- Use least-privilege Snowflake roles
- Enable audit logging in both Snowflake and Databricks
- Use network security groups to restrict access

## Performance Optimization

### 1. Warehouse Sizing

- Use larger warehouses for bulk loads
- Consider multi-cluster warehouses for parallel loading
- Auto-suspend when not in use

```python
SNOWFLAKE_WAREHOUSE = "LARGE_WH"  # For bulk operations
```

### 2. Partition Strategy

```python
# Add partitioning to large tables
loader.load_table_to_delta(
    source_table_full_name="DB.SCHEMA.LARGE_TABLE",
    partition_columns=["date_column", "region"]
)
```

### 3. Batch Size

For large numbers of tables, consider loading in batches:

```python
batch_size = 10
for i in range(0, len(discovered_tables), batch_size):
    batch = discovered_tables[i:i+batch_size]
    results = loader.load_tables_batch(tables=batch, mode=LOAD_MODE)
    print(f"Batch {i//batch_size + 1} complete")
```

### 4. Incremental Loads

For daily refreshes, use append mode with date filtering:

```python
# Modify the Spark read query to include WHERE clause
# This requires customizing the load_table_to_delta method
```

## Troubleshooting

### Common Issues

#### 1. Authentication Failure

**Error**: "Invalid token" or "Authentication failed"

**Solutions**:
- Verify PAT token is valid and not expired
- Check token has required permissions
- Ensure encryption/decryption is working correctly
- Verify Snowflake account identifier format

#### 2. Warehouse Not Running

**Error**: "Warehouse 'X' cannot be resumed"

**Solutions**:
- Start the warehouse manually in Snowflake
- Check warehouse permissions
- Verify warehouse name spelling

#### 3. Unity Catalog Permissions

**Error**: "Permission denied" when creating catalog/schema

**Solutions**:
- Request Unity Catalog admin to grant CREATE CATALOG
- Use existing catalog (update TARGET_CATALOG)
- Check your workspace has Unity Catalog enabled

#### 4. Network Connectivity

**Error**: "Connection timeout" or "Network unreachable"

**Solutions**:
- Check Databricks network configuration
- Verify Snowflake network policy allows Databricks IPs
- Contact your network admin

#### 5. Memory Issues

**Error**: "Out of memory" or executor failures

**Solutions**:
- Use larger Databricks cluster
- Enable auto-scaling
- Load tables in smaller batches
- Increase executor memory

### Debug Mode

Enable verbose logging:

```python
# Add to beginning of notebook
import logging
logging.basicConfig(level=logging.DEBUG)
```

## Monitoring and Observability

### 1. Load Statistics

The notebook provides detailed statistics:

```
LOAD SUMMARY
============================================================
Total tables processed: 25
Successfully loaded: 23
Failed: 2

Errors encountered:
  - DB.SCHEMA.TABLE1: Connection timeout
  - DB.SCHEMA.TABLE2: Permission denied
```

### 2. Table Verification

```python
# Get detailed table information
for table_name in loaded_tables:
    table_info = uc_manager.get_table_info(TARGET_CATALOG, TARGET_SCHEMA, table_name)
    print(f"{table_info['name']}: {table_info['row_count']} rows")
```

### 3. Data Quality Checks

```python
# Add after loading
def validate_row_counts():
    """Compare row counts between source and target."""
    for table in discovered_tables:
        source_count = table['rows']
        target_count = spark.sql(
            f"SELECT COUNT(*) FROM {TARGET_CATALOG}.{TARGET_SCHEMA}.{table['name']}"
        ).collect()[0][0]

        if source_count != target_count:
            print(f"WARNING: Row count mismatch for {table['name']}")
            print(f"  Source: {source_count}, Target: {target_count}")
```

## Scheduling and Automation

### 1. Databricks Jobs

Create a job in Databricks to run this notebook on a schedule:

1. Go to Workflows > Jobs > Create Job
2. Add notebook task: `snowflake_to_databricks_loader`
3. Set schedule (e.g., daily at 2 AM)
4. Configure cluster
5. Set up alerts for failures

### 2. Incremental Updates

For efficient incremental loads, modify the configuration:

```python
# Add to Cell 8.1
INCREMENTAL_COLUMN = "updated_at"
INCREMENTAL_LOOKBACK_DAYS = 1

# Modify loader to add WHERE clause
# This requires customization of the load_table_to_delta method
```

## Cost Optimization

### 1. Snowflake Costs

- Use smallest warehouse that meets performance needs
- Enable auto-suspend (1 minute timeout)
- Use result caching where possible
- Schedule loads during off-peak hours

### 2. Databricks Costs

- Use job clusters instead of all-purpose clusters
- Enable autoscaling
- Use spot instances for non-critical loads
- Optimize cluster size based on data volume

## Support and Contribution

### Getting Help

1. Check the troubleshooting section above
2. Review Databricks documentation: https://docs.databricks.com
3. Review Snowflake documentation: https://docs.snowflake.com
4. Check your organization's internal documentation

### Customization Ideas

- Add data quality checks before/after load
- Implement incremental loading logic
- Add schema evolution handling
- Create audit tables for load history
- Add data transformation logic
- Implement custom error handling
- Add email/Slack notifications

## License

This code is provided as-is for use within your organization.

## Version History

- **v1.0** (2025-10-24): Initial release
  - Snowpark integration for discovery
  - Cryptography-based token encryption
  - Spark connector for data loading
  - Unity Catalog support
  - Batch loading with error handling
  - Metadata tracking
