# Quick Start Guide

Get up and running with the Snowflake to Databricks loader in 5 minutes!

## Prerequisites Checklist

- [ ] Databricks workspace with Unity Catalog enabled
- [ ] Snowflake account with access to tables
- [ ] Snowflake PAT token with SELECT permissions
- [ ] Databricks cluster running (DBR 11.3+ recommended)

## Step-by-Step Setup

### Step 1: Upload the Notebook (1 minute)

1. Open your Databricks workspace
2. Go to **Workspace** > **Users** > **[Your Email]**
3. Right-click > **Import**
4. Upload `snowflake_to_databricks_loader.py`
5. Click **Import**

### Step 2: Create Databricks Secrets (2 minutes)

Option A: Using Databricks CLI
```bash
# Install CLI if needed
pip install databricks-cli

# Configure authentication
databricks configure --token

# Create secret scope
databricks secrets create-scope --scope snowflake

# Add your Snowflake PAT token
databricks secrets put --scope snowflake --key pat_token
# Paste your token when prompted
```

Option B: Using Databricks UI (if enabled)
1. Go to **Settings** > **Secrets**
2. Create scope named `snowflake`
3. Add secret `pat_token` with your Snowflake PAT token

### Step 3: Configure the Notebook (2 minutes)

Open the notebook and find **Cell 8.1** (Main Configuration). Update these values:

```python
# === REQUIRED: Update these values ===
SNOWFLAKE_ACCOUNT = "xy12345.us-east-1"      # Your Snowflake account
SNOWFLAKE_USER = "john.doe@company.com"       # Your Snowflake username
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"            # Your warehouse name
SNOWFLAKE_DATABASE = "ANALYTICS"              # Database to load from
SNOWFLAKE_SCHEMA = "PUBLIC"                   # Schema to load from

# === RECOMMENDED: Use secrets ===
SNOWFLAKE_PAT_TOKEN = dbutils.secrets.get("snowflake", "pat_token")

# === TARGET: Where to store data ===
TARGET_CATALOG = "snowflake_data"
TARGET_SCHEMA = "imported_tables"
```

### Step 4: Run the Notebook (Wait for completion)

1. Click **Run All** at the top
2. Watch the progress in each cell
3. Wait for completion (time varies by data volume)

Expected output:
```
✓ Token encrypted successfully
✓ Connected to Snowflake account: xy12345.us-east-1
✓ Discovery complete: 15 tables found

LOADING TABLES TO DELTA LAKE
================================================================================
[1/15] Processing: ANALYTICS.PUBLIC.CUSTOMERS
  ✓ Successfully loaded to snowflake_data.imported_tables.customers

[2/15] Processing: ANALYTICS.PUBLIC.ORDERS
  ✓ Successfully loaded to snowflake_data.imported_tables.orders

...

LOAD SUMMARY
================================================================================
Total tables processed: 15
Successfully loaded: 15
Failed: 0
```

### Step 5: Verify the Data (30 seconds)

Run this query in a Databricks SQL editor or notebook:

```sql
-- List all loaded tables
SHOW TABLES IN snowflake_data.imported_tables;

-- Query a loaded table
SELECT * FROM snowflake_data.imported_tables.customers LIMIT 10;

-- Check metadata
SELECT
  _source_table,
  _loaded_at,
  COUNT(*) as row_count
FROM snowflake_data.imported_tables.customers
GROUP BY _source_table, _loaded_at;
```

## What Just Happened?

1. **Discovery**: Used Snowpark to scan your Snowflake database and find all tables
2. **Encryption**: Encrypted your PAT token using cryptography library
3. **Loading**: Used Spark to efficiently copy data from Snowflake to Databricks
4. **Storage**: Saved tables as Delta Lake format in Unity Catalog
5. **Metadata**: Added tracking columns to each table

## Your Data is Now Available At

```
Unity Catalog Structure:
========================
snowflake_data                          <- Catalog
└── imported_tables                     <- Schema
    ├── customers                       <- Delta Table
    ├── orders                          <- Delta Table
    ├── products                        <- Delta Table
    └── [all your other tables]         <- Delta Tables
```

Access pattern:
```sql
SELECT * FROM snowflake_data.imported_tables.{table_name}
```

## Next Steps

### Schedule Daily Refreshes

1. Go to **Workflows** > **Jobs** > **Create Job**
2. Add Task:
   - Type: Notebook
   - Source: `snowflake_to_databricks_loader`
3. Schedule: Daily at 2 AM
4. Cluster: Choose or create a job cluster
5. **Create**

### Load Additional Tables

Want to load from a different database or schema? Run this in a new cell:

```python
# Reload with different source
SNOWFLAKE_DATABASE = "SALES"
SNOWFLAKE_SCHEMA = "DAILY"

# Re-run cells 8.4 through 8.7
```

### Refresh Existing Tables

Run this in a new cell:

```python
# Refresh all tables
results = refresh_all_tables(mode="overwrite")
print(f"Refreshed {results['successful']} tables")
```

## Common Issues

### Issue: "Authentication failed"

**Fix**: Check your PAT token
```python
# Test token directly
token = dbutils.secrets.get("snowflake", "pat_token")
print(f"Token length: {len(token)}")  # Should be > 0
print(f"Token starts with: {token[:10]}")  # Should not be empty
```

### Issue: "Warehouse cannot be resumed"

**Fix**: Start your warehouse in Snowflake
1. Log into Snowflake UI
2. Go to **Warehouses**
3. Find your warehouse
4. Click **Start** (▶️)

### Issue: "Permission denied on catalog"

**Fix**: Request catalog permissions
```python
# Use existing catalog instead
TARGET_CATALOG = "main"  # Use your existing catalog
TARGET_SCHEMA = "snowflake_import"
```

### Issue: "No tables found"

**Fix**: Check database/schema names
```python
# Verify connection in new cell
connection_params = snowflake_config.to_connection_params(token_handler)
session = Session.builder.configs(connection_params).create()

# List databases
print("Available databases:")
for db in session.sql("SHOW DATABASES").collect():
    print(f"  - {db['name']}")

# List schemas
print(f"\nSchemas in {SNOWFLAKE_DATABASE}:")
for schema in session.sql(f"SHOW SCHEMAS IN {SNOWFLAKE_DATABASE}").collect():
    print(f"  - {schema['name']}")
```

## Performance Tips

### For Large Tables (>1GB)

```python
# Use larger cluster
# - Node type: i3.2xlarge or larger
# - Workers: 4-8

# Enable partitioning
loader.load_table_to_delta(
    source_table_full_name="DB.SCHEMA.LARGE_TABLE",
    partition_columns=["date", "region"],
    mode="overwrite"
)
```

### For Many Tables (>50)

```python
# Load in batches
batch_size = 10
for i in range(0, len(discovered_tables), batch_size):
    batch = discovered_tables[i:i+batch_size]
    loader.load_tables_batch(tables=batch, mode=LOAD_MODE)
```

## Security Checklist

- [x] PAT token stored in Databricks secrets (not in notebook)
- [x] Encryption key saved separately (not in version control)
- [ ] Secret scope access restricted to authorized users
- [ ] Unity Catalog permissions configured (least privilege)
- [ ] Snowflake network policy allows Databricks IPs
- [ ] Audit logging enabled in both platforms

## Cost Optimization

```python
# Cost-saving configurations
SNOWFLAKE_WAREHOUSE = "SMALL_WH"  # Use smaller warehouse
LOAD_MODE = "append"               # Incremental loads vs full refresh
DISCOVER_ALL_DATABASES = False     # Scan only what you need
```

## Getting Help

1. **Check the full README**: `README_SNOWFLAKE_LOADER.md`
2. **Review configuration**: `config_template.yaml`
3. **Enable debug logging**:
   ```python
   import logging
   logging.basicConfig(level=logging.DEBUG)
   ```

## Success!

You now have:
- ✅ Automated Snowflake to Databricks data pipeline
- ✅ Secure token management with encryption
- ✅ All tables in Unity Catalog as Delta format
- ✅ Metadata tracking for data lineage
- ✅ Production-ready code

**Query your data**:
```sql
SELECT * FROM snowflake_data.imported_tables.customers LIMIT 100;
```

**Celebrate!** 🎉
