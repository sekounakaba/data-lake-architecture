"""
Automated Data Catalog Updater
===============================
Author: Sekouna KABA
Description: Automated script to maintain the Glue Data Catalog by:
             - Running Glue crawlers and waiting for completion
             - Validating table schemas against expected definitions
             - Adding partition keys to tables
             - Updating table properties and classifications
             - Generating catalog documentation
             - Publishing catalog health metrics to CloudWatch

Usage:
    python scripts/catalog_updater.py --environment dev --action crawl
    python scripts/catalog_updater.py --environment dev --action validate
    python scripts/catalog_updater.py --environment dev --action update-partitions
    python scripts/catalog_updater.py --environment dev --action full
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

try:
    import boto3
except ImportError:
    print("ERROR: boto3 is required. Install with: pip install boto3")
    sys.exit(1)

# =============================================================================
# Configuration
# =============================================================================

CATALOG_CONFIG = {
    "dev": {
        "raw_database": "datalake_raw_dev",
        "curated_database": "datalake_curated_dev",
        "analytics_database": "datalake_analytics_dev",
        "crawlers": ["datalake-raw-crawler-dev"],
        "tables": {
            "datalake_raw_dev": {
                "raw_events": {"expected_columns": 14, "format": "json"},
                "raw_orders_csv": {"expected_columns": 12, "format": "csv"},
                "raw_customers": {"expected_columns": 13, "format": "json"},
            },
            "datalake_curated_dev": {
                "customers": {"expected_columns": 18, "format": "parquet", "partition_keys": ["year", "month", "day"]},
                "orders": {"expected_columns": 18, "format": "parquet", "partition_keys": ["year", "month", "day"]},
                "products": {"expected_columns": 16, "format": "parquet", "partition_keys": ["year", "month", "day"]},
            },
            "datalake_analytics_dev": {
                "fct_orders_enriched": {"expected_columns": 30, "format": "parquet"},
                "dim_customers": {"expected_columns": 37, "format": "parquet"},
                "daily_revenue_summary": {"expected_columns": 17, "format": "parquet"},
            },
        },
    },
    "staging": {
        "raw_database": "datalake_raw_staging",
        "curated_database": "datalake_curated_staging",
        "analytics_database": "datalake_analytics_staging",
        "crawlers": ["datalake-raw-crawler-staging"],
        "tables": {},
    },
    "prod": {
        "raw_database": "datalake_raw_prod",
        "curated_database": "datalake_curated_prod",
        "analytics_database": "datalake_analytics_prod",
        "crawlers": ["datalake-raw-crawler-prod"],
        "tables": {},
    },
}

# Expected table properties for governance
EXPECTED_PROPERTIES = {
    "curated": {
        "classification": "parquet",
        "compressionType": "snappy",
        "typeOfData": "curated",
    },
    "analytics": {
        "classification": "parquet",
        "compressionType": "snappy",
        "typeOfData": "analytics",
    },
}

# =============================================================================
# Logging
# =============================================================================

def setup_logging(verbose: bool = False) -> logging.Logger:
    logger = logging.getLogger("catalog_updater")
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(logging.DEBUG if verbose else logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)

    if not logger.handlers:
        logger.addHandler(handler)

    return logger


# =============================================================================
# Glue Catalog Client
# =============================================================================

class GlueCatalogManager:
    """Manager for AWS Glue Data Catalog operations."""

    def __init__(self, region: str, environment: str):
        self.glue_client = boto3.client("glue", region_name=region)
        self.cw_client = boto3.client("cloudwatch", region_name=region)
        self.region = region
        self.environment = environment
        self.config = CATALOG_CONFIG[environment]

    # -----------------------------------------------------------------
    # Crawler Operations
    # -----------------------------------------------------------------

    def run_crawler(self, crawler_name: str, timeout: int = 3600) -> Dict[str, Any]:
        """Start a Glue crawler and wait for completion."""
        logger.info(f"Starting crawler: {crawler_name}")

        try:
            self.glue_client.start_crawler(Name=crawler_name)
        except self.glue_client.exceptions.CrawlerRunningException:
            logger.warning(f"Crawler {crawler_name} is already running, waiting...")
        except Exception as e:
            logger.error(f"Failed to start crawler {crawler_name}: {e}")
            return {"crawler": crawler_name, "status": "error", "error": str(e)}

        # Poll for completion
        start_time = time.time()
        while time.time() - start_time < timeout:
            response = self.glue_client.get_crawler(Name=crawler_name)
            state = response["Crawler"]["State"]
            last_run = response["Crawler"]["LastCrawl"]

            if state == "READY":
                if last_run and last_run.get("Status") == "SUCCEEDED":
                    logger.info(f"Crawler {crawler_name} completed successfully")
                    return {
                        "crawler": crawler_name,
                        "status": "succeeded",
                        "tables_created": last_run.get("TablesCreated", 0),
                        "tables_updated": last_run.get("TablesUpdated", 0),
                        "tables_deleted": last_run.get("TablesDeleted", 0),
                        "duration_seconds": last_run.get("ExecutionTime", 0),
                        "warning_count": len(last_run.get("Warnings", [])),
                    }
                elif last_run and last_run.get("Status") == "FAILED":
                    error_msg = last_run.get("ErrorMessage", "Unknown error")
                    logger.error(f"Crawler {crawler_name} failed: {error_msg}")
                    return {"crawler": crawler_name, "status": "failed", "error": error_msg}

            time.sleep(10)

        logger.warning(f"Crawler {crawler_name} timed out after {timeout}s")
        return {"crawler": crawler_name, "status": "timeout"}

    def run_all_crawlers(self, timeout: int = 3600) -> List[Dict]:
        """Run all configured crawlers."""
        results = []
        for crawler_name in self.config["crawlers"]:
            result = self.run_crawler(crawler_name, timeout)
            results.append(result)
        return results

    # -----------------------------------------------------------------
    # Table Validation
    # -----------------------------------------------------------------

    def get_table(self, database: str, table_name: str) -> Optional[Dict]:
        """Get table definition from Glue catalog."""
        try:
            return self.glue_client.get_table(DatabaseName=database, Name=table_name)["Table"]
        except self.glue_client.exceptions.EntityNotFoundException:
            return None
        except Exception as e:
            logger.error(f"Error fetching table {database}.{table_name}: {e}")
            return None

    def validate_table(self, database: str, table_name: str, expected: Dict) -> Dict:
        """Validate a table against expected configuration."""
        table = self.get_table(database, table_name)

        if not table:
            return {
                "database": database,
                "table": table_name,
                "valid": False,
                "error": "Table not found in catalog",
            }

        issues = []
        columns = table.get("StorageDescriptor", {}).get("Columns", [])
        partition_keys = table.get("PartitionKeys", [])
        properties = table.get("Parameters", {})

        # Check column count
        total_columns = len(columns) + len(partition_keys)
        expected_cols = expected.get("expected_columns", 0)
        if expected_cols and total_columns != expected_cols:
            issues.append(
                f"Column count mismatch: expected {expected_cols}, got {total_columns} "
                f"({len(columns)} regular + {len(partition_keys)} partition)"
            )

        # Check format
        expected_format = expected.get("format")
        table_input_format = table.get("StorageDescriptor", {}).get("InputFormat", "")
        if expected_format == "parquet" and "Parquet" not in table_input_format:
            issues.append(f"Format mismatch: expected parquet, got {table_input_format}")

        # Check partition keys
        expected_partitions = expected.get("partition_keys", [])
        if expected_partitions:
            actual_partitions = [pk["Name"] for pk in partition_keys]
            if set(actual_partitions) != set(expected_partitions):
                issues.append(
                    f"Partition mismatch: expected {expected_partitions}, got {actual_partitions}"
                )

        # Check required properties
        zone = "curated" if "curated" in database else "analytics" if "analytics" in database else None
        if zone:
            for prop, value in EXPECTED_PROPERTIES.get(zone, {}).items():
                if properties.get(prop) != value:
                    issues.append(f"Missing property: {prop}={value} (got {properties.get(prop)})")

        # Check table description
        if not table.get("Description"):
            issues.append("Missing table description")

        return {
            "database": database,
            "table": table_name,
            "valid": len(issues) == 0,
            "column_count": total_columns,
            "partition_count": len(partition_keys),
            "issues": issues,
            "last_updated": table.get("LastUpdated"),
            "created_at": table.get("CreateTime"),
        }

    def validate_all_tables(self) -> Dict[str, Any]:
        """Validate all configured tables."""
        all_results = []
        for database, tables in self.config.get("tables", {}).items():
            for table_name, expected in tables.items():
                result = self.validate_table(database, table_name, expected)
                all_results.append(result)
                status = "VALID" if result["valid"] else "INVALID"
                logger.info(f"  [{status}] {database}.{table_name}")

        valid_count = sum(1 for r in all_results if r["valid"])
        return {
            "total_tables": len(all_results),
            "valid_tables": valid_count,
            "invalid_tables": len(all_results) - valid_count,
            "results": all_results,
        }

    # -----------------------------------------------------------------
    # Partition Management
    # -----------------------------------------------------------------

    def update_partitions(self, database: str, table_name: str) -> Dict:
        """Repair partitions for a table."""
        logger.info(f"Updating partitions for {database}.{table_name}")

        try:
            # Get the table's S3 location
            table = self.get_table(database, table_name)
            if not table:
                return {"database": database, "table": table_name, "status": "not_found"}

            # Use batch_get_partitions to discover existing partitions
            existing_partitions = []
            response = self.glue_client.get_partitions(
                DatabaseName=database,
                TableName=table_name,
                MaxResults=100,
            )
            existing_partitions.extend(response.get("Partitions", []))

            while "NextToken" in response:
                response = self.glue_client.get_partitions(
                    DatabaseName=database,
                    TableName=table_name,
                    NextToken=response["NextToken"],
                    MaxResults=100,
                )
                existing_partitions.extend(response.get("Partitions", []))

            return {
                "database": database,
                "table": table_name,
                "status": "ok",
                "partition_count": len(existing_partitions),
                "location": table.get("StorageDescriptor", {}).get("Location"),
            }

        except Exception as e:
            logger.error(f"Failed to update partitions for {database}.{table_name}: {e}")
            return {"database": database, "table": table_name, "status": "error", "error": str(e)}

    # -----------------------------------------------------------------
    # Table Properties Update
    # -----------------------------------------------------------------

    def update_table_properties(self, database: str, table_name: str) -> Dict:
        """Update governance properties on a table."""
        table = self.get_table(database, table_name)
        if not table:
            return {"status": "not_found"}

        zone = "curated" if "curated" in database else "analytics" if "analytics" in database else None
        properties = dict(table.get("Parameters", {}))

        # Set zone-specific properties
        if zone:
            for prop, value in EXPECTED_PROPERTIES.get(zone, {}).items():
                properties[prop] = value

        # Set common governance properties
        properties["lastCatalogUpdate"] = datetime.utcnow().isoformat()
        properties["managedBy"] = "catalog_updater"
        properties["environment"] = self.environment

        # Get existing table input
        table_input = self.glue_client.get_table(
            DatabaseName=database, Name=table_name
        )["Table"]

        try:
            self.glue_client.update_table(
                DatabaseName=database,
                TableInput={
                    "Name": table_name,
                    "StorageDescriptor": table_input["StorageDescriptor"],
                    "PartitionKeys": table_input.get("PartitionKeys", []),
                    "TableType": table_input.get("TableType", "EXTERNAL_TABLE"),
                    "Parameters": properties,
                    "Description": table_input.get("Description", ""),
                    "ViewOriginalText": table_input.get("ViewOriginalText"),
                    "ViewExpandedText": table_input.get("ViewExpandedText"),
                    "Retention": table_input.get("Retention", 0),
                },
            )
            logger.info(f"Updated properties for {database}.{table_name}")
            return {"status": "updated", "properties_set": len(properties)}

        except Exception as e:
            logger.error(f"Failed to update properties: {e}")
            return {"status": "error", "error": str(e)}

    # -----------------------------------------------------------------
    # Metrics Publishing
    # -----------------------------------------------------------------

    def publish_catalog_metrics(self, validation_report: Dict) -> bool:
        """Publish catalog health metrics to CloudWatch."""
        try:
            self.cw_client.put_metric_data(
                Namespace=f"DataLake/{self.environment}/Catalog",
                MetricData=[
                    {
                        "MetricName": "TotalTables",
                        "Value": validation_report.get("total_tables", 0),
                        "Unit": "Count",
                        "Timestamp": datetime.utcnow(),
                    },
                    {
                        "MetricName": "ValidTables",
                        "Value": validation_report.get("valid_tables", 0),
                        "Unit": "Count",
                        "Timestamp": datetime.utcnow(),
                    },
                    {
                        "MetricName": "InvalidTables",
                        "Value": validation_report.get("invalid_tables", 0),
                        "Unit": "Count",
                        "Timestamp": datetime.utcnow(),
                    },
                    {
                        "MetricName": "CatalogHealth",
                        "Value": 1.0 if validation_report.get("invalid_tables", 0) == 0 else 0.0,
                        "Unit": "None",
                        "Timestamp": datetime.utcnow(),
                    },
                ],
            )
            return True
        except Exception as e:
            logger.error(f"Failed to publish metrics: {e}")
            return False

    # -----------------------------------------------------------------
    # Catalog Documentation Generator
    # -----------------------------------------------------------------

    def generate_catalog_docs(self) -> Dict:
        """Generate a comprehensive catalog documentation."""
        docs = {"databases": [], "generated_at": datetime.utcnow().isoformat()}

        for db_key in ["raw_database", "curated_database", "analytics_database"]:
            db_name = self.config[db_key]
            try:
                tables_response = self.glue_client.get_tables(DatabaseName=db_name)
                tables = tables_response.get("TableList", [])

                db_doc = {
                    "name": db_name,
                    "table_count": len(tables),
                    "tables": [],
                }

                for table in tables:
                    columns = table.get("StorageDescriptor", {}).get("Columns", [])
                    partition_keys = table.get("PartitionKeys", [])
                    db_doc["tables"].append({
                        "name": table["Name"],
                        "description": table.get("Description", ""),
                        "location": table.get("StorageDescriptor", {}).get("Location"),
                        "classification": table.get("Parameters", {}).get("classification"),
                        "column_count": len(columns),
                        "columns": [
                            {
                                "name": c["Name"],
                                "type": c["Type"],
                                "comment": c.get("Comment", ""),
                            }
                            for c in columns
                        ],
                        "partition_keys": [
                            {"name": pk["Name"], "type": pk["Type"]}
                            for pk in partition_keys
                        ],
                        "created": table.get("CreateTime"),
                        "updated": table.get("LastUpdated"),
                    })

                docs["databases"].append(db_doc)

            except self.glue_client.exceptions.EntityNotFoundException:
                logger.warning(f"Database {db_name} not found")

        return docs


# =============================================================================
# CLI
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Data Catalog Updater")
    parser.add_argument("--environment", "-e", default="dev",
                        choices=["dev", "staging", "prod"])
    parser.add_argument("--region", "-r", default="eu-west-1")
    parser.add_argument("--action", "-a", default="full",
                        choices=["crawl", "validate", "update-partitions",
                                 "update-properties", "docs", "full"])
    parser.add_argument("--output", "-o", default=None)
    parser.add_argument("--crawler-timeout", type=int, default=3600)
    parser.add_argument("--publish-metrics", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true")

    args = parser.parse_args()
    logger = setup_logging(args.verbose)

    manager = GlueCatalogManager(args.region, args.environment)
    report = {}

    if args.action in ["crawl", "full"]:
        logger.info("=" * 60)
        logger.info("STEP 1: Running Glue Crawlers")
        logger.info("=" * 60)
        report["crawlers"] = manager.run_all_crawlers(args.crawler_timeout)

    if args.action in ["validate", "full"]:
        logger.info("=" * 60)
        logger.info("STEP 2: Validating Catalog Tables")
        logger.info("=" * 60)
        report["validation"] = manager.validate_all_tables()

        if args.publish_metrics:
            manager.publish_catalog_metrics(report["validation"])

    if args.action in ["update-partitions", "full"]:
        logger.info("=" * 60)
        logger.info("STEP 3: Updating Partitions")
        logger.info("=" * 60)
        partitions = []
        for database, tables in manager.config.get("tables", {}).items():
            for table_name in tables:
                result = manager.update_partitions(database, table_name)
                partitions.append(result)
        report["partitions"] = partitions

    if args.action in ["update-properties", "full"]:
        logger.info("=" * 60)
        logger.info("STEP 4: Updating Table Properties")
        logger.info("=" * 60)
        props = []
        for database, tables in manager.config.get("tables", {}).items():
            for table_name in tables:
                result = manager.update_table_properties(database, table_name)
                props.append(result)
        report["properties"] = props

    if args.action in ["docs", "full"]:
        logger.info("=" * 60)
        logger.info("STEP 5: Generating Catalog Documentation")
        logger.info("=" * 60)
        report["catalog_docs"] = manager.generate_catalog_docs()

    if args.output:
        with open(args.output, "w") as f:
            json.dump(report, f, indent=2, default=str)
        logger.info(f"Report written to {args.output}")
    else:
        print(json.dumps(report, indent=2, default=str))

    logger.info("Catalog update completed.")


if __name__ == "__main__":
    main()
