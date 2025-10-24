# Databricks notebook source
# MAGIC %md
# MAGIC # Production Setup Example - Snowflake to Databricks Loader
# MAGIC
# MAGIC This notebook demonstrates production-ready configuration using:
# MAGIC - Databricks secrets for all sensitive data
# MAGIC - Environment-based configuration
# MAGIC - Error handling and notifications
# MAGIC - Audit logging
# MAGIC - Incremental loading patterns

# COMMAND ----------

# DBTITLE 1,Install Dependencies
%pip install snowflake-snowpark-python cryptography --quiet
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Production Configuration with Secrets
"""
Production Configuration Pattern:
- All secrets stored in Databricks Secret Scopes
- Configuration separated by environment
- No hardcoded credentials
"""

import os
from typing import Dict, Any

class ProductionConfig:
    """Production configuration loaded from secrets and widgets."""

    def __init__(self, environment: str = "production"):
        self.environment = environment
        self.secret_scope = "snowflake"

        # Load configuration from secrets
        self.snowflake_config = self._load_snowflake_config()
        self.databricks_config = self._load_databricks_config()
        self.notification_config = self._load_notification_config()

    def _load_snowflake_config(self) -> Dict[str, str]:
        """Load Snowflake configuration from secrets."""
        return {
            "account": dbutils.secrets.get(self.secret_scope, "account"),
            "user": dbutils.secrets.get(self.secret_scope, "user"),
            "encrypted_token": dbutils.secrets.get(self.secret_scope, "pat_token"),
            "warehouse": dbutils.secrets.get(self.secret_scope, "warehouse"),
            "database": dbutils.secrets.get(self.secret_scope, "database"),
            "schema": dbutils.secrets.get(self.secret_scope, "schema"),
            "role": dbutils.secrets.get(self.secret_scope, "role"),
            "encryption_key": dbutils.secrets.get(self.secret_scope, "encryption_key")
        }

    def _load_databricks_config(self) -> Dict[str, str]:
        """Load Databricks configuration."""
        # These can be parameterized via widgets for flexibility
        return {
            "catalog": dbutils.widgets.get("catalog") if self._widget_exists("catalog") else "snowflake_data",
            "schema": dbutils.widgets.get("schema") if self._widget_exists("schema") else f"imported_{self.environment}",
            "mode": dbutils.widgets.get("mode") if self._widget_exists("mode") else "overwrite"
        }

    def _load_notification_config(self) -> Dict[str, Any]:
        """Load notification configuration."""
        return {
            "enabled": True,
            "email_recipients": dbutils.secrets.get(self.secret_scope, "notification_email").split(","),
            "slack_webhook": dbutils.secrets.get(self.secret_scope, "slack_webhook")
        }

    def _widget_exists(self, name: str) -> bool:
        """Check if a widget exists."""
        try:
            dbutils.widgets.get(name)
            return True
        except:
            return False


# COMMAND ----------

# DBTITLE 1,Create Widgets for Runtime Configuration
"""
Create widgets for runtime parameters.
This allows the job to be configured without changing code.
"""

dbutils.widgets.removeAll()

dbutils.widgets.dropdown("environment", "production", ["development", "staging", "production"], "Environment")
dbutils.widgets.text("catalog", "snowflake_data", "Target Catalog")
dbutils.widgets.text("schema", "imported_tables", "Target Schema")
dbutils.widgets.dropdown("mode", "overwrite", ["overwrite", "append"], "Load Mode")
dbutils.widgets.text("table_filter", "", "Table Name Filter (optional)")
dbutils.widgets.dropdown("send_notifications", "true", ["true", "false"], "Send Notifications")

# COMMAND ----------

# DBTITLE 1,Import Required Libraries
import json
import traceback
from datetime import datetime
from typing import List, Dict, Optional
import requests

# Import the loader classes (assuming they're in a separate module or included)
# For this example, we'll assume they're imported from the main notebook
# In production, you'd package these as a library

# COMMAND ----------

# DBTITLE 1,Notification System
class NotificationManager:
    """Manages notifications for job status."""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.enabled = config.get("enabled", False)

    def send_success_notification(self, results: Dict[str, Any], duration_seconds: float):
        """Send success notification."""
        if not self.enabled:
            return

        message = self._format_success_message(results, duration_seconds)

        # Send email
        if self.config.get("email_recipients"):
            self._send_email(
                recipients=self.config["email_recipients"],
                subject="✅ Snowflake Load Job Successful",
                body=message
            )

        # Send Slack notification
        if self.config.get("slack_webhook"):
            self._send_slack(
                webhook_url=self.config["slack_webhook"],
                message=message,
                color="good"
            )

    def send_failure_notification(self, error: str, traceback_str: str):
        """Send failure notification."""
        if not self.enabled:
            return

        message = self._format_failure_message(error, traceback_str)

        # Send email
        if self.config.get("email_recipients"):
            self._send_email(
                recipients=self.config["email_recipients"],
                subject="❌ Snowflake Load Job Failed",
                body=message
            )

        # Send Slack notification
        if self.config.get("slack_webhook"):
            self._send_slack(
                webhook_url=self.config["slack_webhook"],
                message=message,
                color="danger"
            )

    def _format_success_message(self, results: Dict[str, Any], duration_seconds: float) -> str:
        """Format success message."""
        duration_minutes = duration_seconds / 60

        message = f"""
Snowflake to Databricks Load - Success ✅

Environment: {dbutils.widgets.get("environment")}
Execution Time: {duration_minutes:.2f} minutes

Results:
- Total Tables: {results['total']}
- Successful: {results['successful']}
- Failed: {results['failed']}

Target: {dbutils.widgets.get("catalog")}.{dbutils.widgets.get("schema")}
Mode: {dbutils.widgets.get("mode")}
Timestamp: {datetime.now().isoformat()}
"""

        if results.get('errors'):
            message += "\n\nErrors:\n"
            for error in results['errors'][:5]:  # Show first 5 errors
                message += f"- {error['table']}: {error['error']}\n"

        return message

    def _format_failure_message(self, error: str, traceback_str: str) -> str:
        """Format failure message."""
        return f"""
Snowflake to Databricks Load - Failed ❌

Environment: {dbutils.widgets.get("environment")}
Timestamp: {datetime.now().isoformat()}

Error:
{error}

Traceback:
{traceback_str[:1000]}  # Truncate to first 1000 chars
"""

    def _send_email(self, recipients: List[str], subject: str, body: str):
        """Send email notification."""
        try:
            # Use Databricks email utility or external service
            # This is a placeholder - implement based on your email service
            print(f"Would send email to {recipients}: {subject}")
            # dbutils.notebook.email(recipients, subject, body)
        except Exception as e:
            print(f"Failed to send email: {e}")

    def _send_slack(self, webhook_url: str, message: str, color: str):
        """Send Slack notification."""
        try:
            payload = {
                "attachments": [{
                    "color": color,
                    "text": message,
                    "footer": "Snowflake to Databricks Loader",
                    "ts": int(datetime.now().timestamp())
                }]
            }

            response = requests.post(webhook_url, json=payload)
            response.raise_for_status()
            print("Slack notification sent successfully")
        except Exception as e:
            print(f"Failed to send Slack notification: {e}")


# COMMAND ----------

# DBTITLE 1,Audit Logger
class AuditLogger:
    """Logs load operations to audit table."""

    def __init__(self, spark, catalog: str, schema: str):
        self.spark = spark
        self.audit_table = f"{catalog}.{schema}._load_audit"
        self._ensure_audit_table_exists()

    def _ensure_audit_table_exists(self):
        """Create audit table if it doesn't exist."""
        try:
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.audit_table} (
                    load_id STRING,
                    environment STRING,
                    source_database STRING,
                    source_schema STRING,
                    source_table STRING,
                    target_catalog STRING,
                    target_schema STRING,
                    target_table STRING,
                    load_mode STRING,
                    row_count BIGINT,
                    status STRING,
                    error_message STRING,
                    started_at TIMESTAMP,
                    completed_at TIMESTAMP,
                    duration_seconds DOUBLE,
                    loaded_by STRING,
                    job_id STRING,
                    run_id STRING
                )
                USING DELTA
                PARTITIONED BY (status, DATE(started_at))
            """)
            print(f"✓ Audit table ready: {self.audit_table}")
        except Exception as e:
            print(f"Warning: Could not create audit table: {e}")

    def log_load(
        self,
        load_id: str,
        source_table: str,
        target_table: str,
        status: str,
        row_count: Optional[int] = None,
        error_message: Optional[str] = None,
        started_at: Optional[datetime] = None,
        completed_at: Optional[datetime] = None
    ):
        """Log a load operation."""
        try:
            # Parse source table
            parts = source_table.split(".")
            source_db = parts[0] if len(parts) > 0 else ""
            source_schema = parts[1] if len(parts) > 1 else ""
            source_tbl = parts[2] if len(parts) > 2 else source_table

            # Parse target table
            target_parts = target_table.split(".")
            target_catalog = target_parts[0] if len(target_parts) > 0 else ""
            target_schema = target_parts[1] if len(target_parts) > 1 else ""
            target_tbl = target_parts[2] if len(target_parts) > 2 else target_table

            # Calculate duration
            duration = None
            if started_at and completed_at:
                duration = (completed_at - started_at).total_seconds()

            # Get job context
            job_id = dbutils.notebook.entry_point.getDbutils().notebook().getContext().jobId().getOrElse(None)
            run_id = dbutils.notebook.entry_point.getDbutils().notebook().getContext().tags().get("runId").getOrElse(None)
            loaded_by = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()

            # Insert audit record
            audit_data = [{
                "load_id": load_id,
                "environment": dbutils.widgets.get("environment"),
                "source_database": source_db,
                "source_schema": source_schema,
                "source_table": source_tbl,
                "target_catalog": target_catalog,
                "target_schema": target_schema,
                "target_table": target_tbl,
                "load_mode": dbutils.widgets.get("mode"),
                "row_count": row_count,
                "status": status,
                "error_message": error_message,
                "started_at": started_at,
                "completed_at": completed_at,
                "duration_seconds": duration,
                "loaded_by": loaded_by,
                "job_id": str(job_id) if job_id else None,
                "run_id": str(run_id) if run_id else None
            }]

            df = spark.createDataFrame(audit_data)
            df.write.format("delta").mode("append").saveAsTable(self.audit_table)

        except Exception as e:
            print(f"Warning: Could not write audit log: {e}")


# COMMAND ----------

# DBTITLE 1,Main Execution with Error Handling
def main():
    """Main execution function with comprehensive error handling."""

    start_time = datetime.now()
    load_id = f"{start_time.strftime('%Y%m%d_%H%M%S')}_{dbutils.widgets.get('environment')}"

    # Initialize components
    config = ProductionConfig(environment=dbutils.widgets.get("environment"))
    notifier = NotificationManager(config.notification_config)
    audit_logger = AuditLogger(
        spark,
        catalog=config.databricks_config["catalog"],
        schema=config.databricks_config["schema"]
    )

    try:
        print("=" * 80)
        print("SNOWFLAKE TO DATABRICKS LOAD JOB")
        print("=" * 80)
        print(f"Environment: {config.environment}")
        print(f"Load ID: {load_id}")
        print(f"Started: {start_time.isoformat()}")
        print("=" * 80)

        # Initialize token handler
        token_handler = SecureTokenHandler(
            encryption_key=config.snowflake_config["encryption_key"]
        )

        # Create Snowflake configuration
        snowflake_config = SnowflakeConfig(
            account=config.snowflake_config["account"],
            user=config.snowflake_config["user"],
            encrypted_token=config.snowflake_config["encrypted_token"],
            warehouse=config.snowflake_config["warehouse"],
            database=config.snowflake_config["database"],
            schema=config.snowflake_config["schema"],
            role=config.snowflake_config["role"],
            encryption_key=config.snowflake_config["encryption_key"]
        )

        # Create Snowpark session
        print("\n1. Connecting to Snowflake...")
        connection_params = snowflake_config.to_connection_params(token_handler)
        snowpark_session = Session.builder.configs(connection_params).create()
        print(f"   ✓ Connected to {config.snowflake_config['account']}")

        # Discover tables
        print("\n2. Discovering tables...")
        discovery = SnowflakeTableDiscovery(snowpark_session)
        discovered_tables = discovery.discover_all_tables(
            database=config.snowflake_config["database"],
            schema_pattern=None
        )

        # Apply table filter if specified
        table_filter = dbutils.widgets.get("table_filter")
        if table_filter:
            discovered_tables = [
                t for t in discovered_tables
                if table_filter.lower() in t['name'].lower()
            ]
            print(f"   Applied filter '{table_filter}': {len(discovered_tables)} tables match")

        print(f"   ✓ Discovered {len(discovered_tables)} tables")

        # Setup Unity Catalog
        print("\n3. Setting up Unity Catalog...")
        uc_manager = UnityCatalogManager(spark)
        uc_manager.create_catalog(
            config.databricks_config["catalog"],
            comment=f"Snowflake data - {config.environment}"
        )
        uc_manager.create_schema(
            config.databricks_config["catalog"],
            config.databricks_config["schema"],
            comment=f"Load ID: {load_id}"
        )
        print(f"   ✓ Target: {config.databricks_config['catalog']}.{config.databricks_config['schema']}")

        # Load tables
        print("\n4. Loading tables...")
        loader = SnowflakeToDeltaLoader(
            spark=spark,
            snowflake_config=snowflake_config,
            target_catalog=config.databricks_config["catalog"],
            target_schema=config.databricks_config["schema"],
            token_handler=token_handler
        )

        results = loader.load_tables_batch(
            tables=discovered_tables,
            mode=config.databricks_config["mode"],
            skip_on_error=True
        )

        # Close Snowpark session
        snowpark_session.close()

        # Calculate duration
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()

        # Print summary
        print("\n" + "=" * 80)
        print("LOAD COMPLETE")
        print("=" * 80)
        print(f"Duration: {duration:.2f} seconds ({duration/60:.2f} minutes)")
        print(f"Successful: {results['successful']}/{results['total']}")
        print(f"Failed: {results['failed']}/{results['total']}")
        print("=" * 80)

        # Send success notification
        if dbutils.widgets.get("send_notifications") == "true":
            notifier.send_success_notification(results, duration)

        # Return results for job monitoring
        return {
            "status": "SUCCESS",
            "load_id": load_id,
            "results": results,
            "duration_seconds": duration
        }

    except Exception as e:
        # Handle failure
        error_message = str(e)
        traceback_str = traceback.format_exc()

        print("\n" + "=" * 80)
        print("LOAD FAILED")
        print("=" * 80)
        print(f"Error: {error_message}")
        print(f"\nTraceback:\n{traceback_str}")
        print("=" * 80)

        # Send failure notification
        if dbutils.widgets.get("send_notifications") == "true":
            notifier.send_failure_notification(error_message, traceback_str)

        # Re-raise the exception
        raise


# COMMAND ----------

# DBTITLE 1,Execute Main Function
# Run the main function
result = main()

# Display results
displayHTML(f"""
<h2>Load Job Complete ✅</h2>
<table>
  <tr><th>Load ID</th><td>{result['load_id']}</td></tr>
  <tr><th>Status</th><td>{result['status']}</td></tr>
  <tr><th>Total Tables</th><td>{result['results']['total']}</td></tr>
  <tr><th>Successful</th><td>{result['results']['successful']}</td></tr>
  <tr><th>Failed</th><td>{result['results']['failed']}</td></tr>
  <tr><th>Duration</th><td>{result['duration_seconds']:.2f} seconds</td></tr>
</table>
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Audit Logs

# COMMAND ----------

# DBTITLE 1,View Recent Loads
# View recent load operations
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

audit_query = f"""
SELECT
  load_id,
  environment,
  source_table,
  target_table,
  status,
  row_count,
  duration_seconds,
  started_at,
  loaded_by
FROM {catalog}.{schema}._load_audit
WHERE DATE(started_at) >= CURRENT_DATE - INTERVAL 7 DAYS
ORDER BY started_at DESC
LIMIT 100
"""

display(spark.sql(audit_query))

# COMMAND ----------

# DBTITLE 1,Load Success Rate by Day
success_rate_query = f"""
SELECT
  DATE(started_at) as load_date,
  COUNT(*) as total_loads,
  SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_loads,
  SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_loads,
  ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate_pct,
  ROUND(AVG(duration_seconds), 2) as avg_duration_seconds
FROM {catalog}.{schema}._load_audit
WHERE DATE(started_at) >= CURRENT_DATE - INTERVAL 30 DAYS
GROUP BY DATE(started_at)
ORDER BY load_date DESC
"""

display(spark.sql(success_rate_query))
