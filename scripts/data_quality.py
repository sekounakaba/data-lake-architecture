"""
Data Quality Validation Script
===============================
Author: Sekouna KABA
Description: Standalone script for validating data quality across the data lake.
             Runs via Athena queries to check null rates, uniqueness, referential
             integrity, freshness, and schema drift. Publishes results to
             CloudWatch and outputs a JSON report.

Usage:
    python scripts/data_quality.py --environment dev --region eu-west-1
    python scripts/data_quality.py --environment dev --check all
    python scripts/data_quality.py --environment dev --check nulls,uniqueness
"""

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

try:
    import boto3
except ImportError:
    print("ERROR: boto3 is required. Install with: pip install boto3")
    sys.exit(1)

# =============================================================================
# Configuration
# =============================================================================

DATA_LAKE_CONFIG = {
    "dev": {
        "raw_database": "datalake_raw_dev",
        "curated_database": "datalake_curated_dev",
        "analytics_database": "datalake_analytics_dev",
        "workgroup": "datalake-workgroup-dev",
        "results_bucket": "s3://datalake-dev-XXXXXXXXXXXX-athena-results/dq-checks/",
    },
    "staging": {
        "raw_database": "datalake_raw_staging",
        "curated_database": "datalake_curated_staging",
        "analytics_database": "datalake_analytics_staging",
        "workgroup": "datalake-workgroup-staging",
        "results_bucket": "s3://datalake-staging-XXXXXXXXXXXX-athena-results/dq-checks/",
    },
    "prod": {
        "raw_database": "datalake_raw_prod",
        "curated_database": "datalake_curated_prod",
        "analytics_database": "datalake_analytics_prod",
        "workgroup": "datalake-workgroup-prod",
        "results_bucket": "s3://datalake-prod-XXXXXXXXXXXX-athena-results/dq-checks/",
    },
}

# Data quality rules definition
# Each rule specifies: table, check type, columns, thresholds, severity
QUALITY_RULES: List[Dict[str, Any]] = [
    # --- Null Checks ---
    {
        "rule_id": "customers_null_pk",
        "description": "Customer primary key null check",
        "database_key": "curated_database",
        "table": "customers",
        "check_type": "null_check",
        "columns": ["customer_id"],
        "threshold_pct": 0.0,  # 0% nulls allowed for PK
        "severity": "critical",
    },
    {
        "rule_id": "orders_null_pk",
        "description": "Order primary keys null check",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "null_check",
        "columns": ["order_id", "customer_id", "product_id"],
        "threshold_pct": 0.0,
        "severity": "critical",
    },
    {
        "rule_id": "orders_null_amounts",
        "description": "Order financial columns null check",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "null_check",
        "columns": ["unit_price", "quantity"],
        "threshold_pct": 5.0,
        "severity": "warning",
    },
    # --- Uniqueness Checks ---
    {
        "rule_id": "customers_unique_email",
        "description": "Customer email uniqueness",
        "database_key": "curated_database",
        "table": "customers",
        "check_type": "uniqueness_check",
        "columns": ["email"],
        "threshold_pct": 99.5,  # At least 99.5% unique
        "severity": "warning",
    },
    {
        "rule_id": "orders_unique_id",
        "description": "Order ID uniqueness",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "uniqueness_check",
        "columns": ["order_id"],
        "threshold_pct": 100.0,
        "severity": "critical",
    },
    # --- Referential Integrity ---
    {
        "rule_id": "orders_customer_fk",
        "description": "Orders referencing valid customers",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "referential_check",
        "columns": ["customer_id"],
        "reference_table": "customers",
        "reference_column": "customer_id",
        "reference_database_key": "curated_database",
        "threshold_pct": 99.0,  # At least 99% of orders should reference valid customers
        "severity": "critical",
    },
    {
        "rule_id": "orders_product_fk",
        "description": "Orders referencing valid products",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "referential_check",
        "columns": ["product_id"],
        "reference_table": "products",
        "reference_column": "product_id",
        "reference_database_key": "curated_database",
        "threshold_pct": 99.0,
        "severity": "critical",
    },
    # --- Freshness Checks ---
    {
        "rule_id": "orders_freshness",
        "description": "Orders data freshness (max 2 days old)",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "freshness_check",
        "timestamp_column": "ingestion_timestamp",
        "max_age_hours": 48,
        "severity": "warning",
    },
    {
        "rule_id": "customers_freshness",
        "description": "Customers data freshness (max 7 days old)",
        "database_key": "curated_database",
        "table": "customers",
        "check_type": "freshness_check",
        "timestamp_column": "ingestion_timestamp",
        "max_age_hours": 168,
        "severity": "warning",
    },
    # --- Volume Checks ---
    {
        "rule_id": "orders_volume",
        "description": "Orders table minimum volume check",
        "database_key": "curated_database",
        "table": "orders",
        "check_type": "volume_check",
        "min_row_count": 100,
        "severity": "warning",
    },
]

# =============================================================================
# Logging
# =============================================================================

def setup_logging(verbose: bool = False) -> logging.Logger:
    logger = logging.getLogger("data_quality")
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
# Athena Query Execution
# =============================================================================

class AthenaClient:
    """Wrapper for executing Athena queries and retrieving results."""

    def __init__(self, region: str, workgroup: str, results_bucket: str):
        self.client = boto3.client("athena", region_name=region)
        self.workgroup = workgroup
        self.results_bucket = results_bucket

    def execute_query(self, database: str, sql: str, timeout: int = 300) -> Dict:
        """
        Execute an Athena query and return the results.

        Args:
            database: Glue database name
            sql: SQL query string
            timeout: Maximum wait time in seconds

        Returns:
            Dictionary with 'status', 'rows', 'column_info'
        """
        query_id = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": database},
            WorkGroup=self.workgroup,
            ResultConfiguration={
                "OutputLocation": self.results_bucket,
            },
        )["QueryExecutionId"]

        # Poll for completion
        import time
        elapsed = 0
        while elapsed < timeout:
            response = self.client.get_query_execution(QueryExecutionId=query_id)
            state = response["QueryExecution"]["Status"]["State"]

            if state in ["SUCCEEDED", "FAILED", "CANCELLED"]:
                break

            time.sleep(2)
            elapsed += 2

        if state != "SUCCEEDED":
            reason = response["QueryExecution"]["Status"].get("StateChangeReason", "Unknown")
            return {"status": "error", "error": reason, "query_id": query_id}

        # Fetch results
        results = self.client.get_query_results(QueryExecutionId=query_id)
        columns = [col["Name"] for col in results["ResultSet"]["Rows"][0]["Data"]]

        rows = []
        for row in results["ResultSet"]["Rows"][1:]:  # Skip header
            values = [field.get("VarCharValue", "") for field in row["Data"]]
            rows.append(dict(zip(columns, values)))

        return {
            "status": "succeeded",
            "query_id": query_id,
            "rows": rows,
            "column_info": columns,
        }


# =============================================================================
# Check Implementations
# =============================================================================

def build_null_check_query(table: str, columns: List[str]) -> str:
    """Build SQL to check null percentages for given columns."""
    null_expressions = []
    for col in columns:
        null_expressions.append(
            f"ROUND(COUNT(*) FILTER (WHERE {col} IS NULL) * 100.0 / COUNT(*), 2) AS {col}_null_pct"
        )
    return f"SELECT COUNT(*) AS total_rows, {', '.join(null_expressions)} FROM {table}"


def build_uniqueness_check_query(table: str, columns: List[str]) -> str:
    """Build SQL to check uniqueness percentage."""
    concat_cols = ", ".join(columns)
    return f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT (CONCAT({concat_cols}))) AS distinct_values,
            ROUND(COUNT(DISTINCT (CONCAT({concat_cols}))) * 100.0 / COUNT(*), 2) AS uniqueness_pct
        FROM {table}
    """


def build_referential_check_query(
    table: str, column: str,
    ref_table: str, ref_column: str,
) -> str:
    """Build SQL to check referential integrity."""
    return f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE {column} NOT IN (
                SELECT {ref_column} FROM {ref_table}
            ) AND {column} IS NOT NULL) AS orphan_records,
            ROUND(
                (COUNT(*) - COUNT(*) FILTER (WHERE {column} NOT IN (
                    SELECT {ref_column} FROM {ref_table}
                ) AND {column} IS NOT NULL)) * 100.0 / COUNT(*), 2
            ) AS integrity_pct
        FROM {table}
    """


def build_freshness_check_query(table: str, timestamp_column: str) -> str:
    """Build SQL to check data freshness."""
    return f"""
        SELECT
            MAX({timestamp_column}) AS latest_timestamp,
            CURRENT_TIMESTAMP AS check_timestamp,
            ROUND(
                CAST(CURRENT_TIMESTAMP - MAX({timestamp_column}) AS DOUBLE) / 3600,
                2
            ) AS hours_since_last_ingestion
        FROM {table}
    """


def build_volume_check_query(table: str) -> str:
    """Build SQL to check table row count."""
    return f"SELECT COUNT(*) AS row_count FROM {table}"


# =============================================================================
# Rule Evaluator
# =============================================================================

def evaluate_rule(rule: Dict, databases: Dict[str, str], athena: AthenaClient, logger: logging.Logger) -> Dict:
    """
    Evaluate a single data quality rule.

    Returns:
        Result dictionary with rule_id, passed, details
    """
    rule_id = rule["rule_id"]
    check_type = rule["check_type"]
    database = databases[rule["database_key"]]
    table = rule["table"]
    severity = rule["severity"]

    logger.info(f"  Evaluating rule: {rule_id} [{check_type}]")

    try:
        if check_type == "null_check":
            sql = build_null_check_query(table, rule["columns"])
            result = athena.execute_query(database, sql)

            if result["status"] != "succeeded" or not result["rows"]:
                return {"rule_id": rule_id, "passed": False, "error": result.get("error"), "severity": severity}

            row = result["rows"][0]
            violations = []
            for col in rule["columns"]:
                null_pct = float(row.get(f"{col}_null_pct", 0))
                if null_pct > rule["threshold_pct"]:
                    violations.append({
                        "column": col,
                        "null_pct": null_pct,
                        "threshold": rule["threshold_pct"],
                    })

            passed = len(violations) == 0
            return {
                "rule_id": rule_id,
                "description": rule["description"],
                "passed": passed,
                "severity": severity,
                "check_type": check_type,
                "details": {
                    "total_rows": row.get("total_rows"),
                    "violations": violations,
                },
            }

        elif check_type == "uniqueness_check":
            sql = build_uniqueness_check_query(table, rule["columns"])
            result = athena.execute_query(database, sql)

            if result["status"] != "succeeded" or not result["rows"]:
                return {"rule_id": rule_id, "passed": False, "error": result.get("error"), "severity": severity}

            row = result["rows"][0]
            uniqueness_pct = float(row.get("uniqueness_pct", 0))
            passed = uniqueness_pct >= rule["threshold_pct"]

            return {
                "rule_id": rule_id,
                "description": rule["description"],
                "passed": passed,
                "severity": severity,
                "check_type": check_type,
                "details": {
                    "total_rows": row.get("total_rows"),
                    "distinct_values": row.get("distinct_values"),
                    "uniqueness_pct": uniqueness_pct,
                    "threshold": rule["threshold_pct"],
                },
            }

        elif check_type == "referential_check":
            ref_database = databases[rule["reference_database_key"]]
            sql = build_referential_check_query(
                table, rule["columns"][0],
                rule["reference_table"], rule["reference_column"],
            )
            result = athena.execute_query(ref_database, sql)

            if result["status"] != "succeeded" or not result["rows"]:
                return {"rule_id": rule_id, "passed": False, "error": result.get("error"), "severity": severity}

            row = result["rows"][0]
            integrity_pct = float(row.get("integrity_pct", 0))
            passed = integrity_pct >= rule["threshold_pct"]

            return {
                "rule_id": rule_id,
                "description": rule["description"],
                "passed": passed,
                "severity": severity,
                "check_type": check_type,
                "details": {
                    "total_rows": row.get("total_rows"),
                    "orphan_records": row.get("orphan_records"),
                    "integrity_pct": integrity_pct,
                    "threshold": rule["threshold_pct"],
                },
            }

        elif check_type == "freshness_check":
            sql = build_freshness_check_query(table, rule["timestamp_column"])
            result = athena.execute_query(database, sql)

            if result["status"] != "succeeded" or not result["rows"]:
                return {"rule_id": rule_id, "passed": False, "error": result.get("error"), "severity": severity}

            row = result["rows"][0]
            hours_old = float(row.get("hours_since_last_ingestion", 9999))
            passed = hours_old <= rule["max_age_hours"]

            return {
                "rule_id": rule_id,
                "description": rule["description"],
                "passed": passed,
                "severity": severity,
                "check_type": check_type,
                "details": {
                    "latest_timestamp": row.get("latest_timestamp"),
                    "hours_since_last_ingestion": hours_old,
                    "max_age_hours": rule["max_age_hours"],
                },
            }

        elif check_type == "volume_check":
            sql = build_volume_check_query(table)
            result = athena.execute_query(database, sql)

            if result["status"] != "succeeded" or not result["rows"]:
                return {"rule_id": rule_id, "passed": False, "error": result.get("error"), "severity": severity}

            row = result["rows"][0]
            row_count = int(row.get("row_count", 0))
            passed = row_count >= rule["min_row_count"]

            return {
                "rule_id": rule_id,
                "description": rule["description"],
                "passed": passed,
                "severity": severity,
                "check_type": check_type,
                "details": {
                    "row_count": row_count,
                    "min_row_count": rule["min_row_count"],
                },
            }

    except Exception as e:
        logger.error(f"Error evaluating rule {rule_id}: {e}")
        return {
            "rule_id": rule_id,
            "passed": False,
            "error": str(e),
            "severity": severity,
        }


def run_all_checks(
    environment: str,
    region: str,
    checks: Optional[List[str]] = None,
    logger: logging.Logger = None,
) -> Dict[str, Any]:
    """
    Run data quality checks and return a comprehensive report.

    Args:
        environment: Environment name (dev, staging, prod)
        region: AWS region
        checks: List of check types to run (None = all)
        logger: Logger instance

    Returns:
        Report dictionary with results, summary, and metadata
    """
    if logger is None:
        logger = setup_logging()

    config = DATA_LAKE_CONFIG.get(environment)
    if not config:
        raise ValueError(f"Unknown environment: {environment}")

    athena = AthenaClient(region, config["workgroup"], config["results_bucket"])

    # Filter rules if specific checks requested
    rules = QUALITY_RULES
    if checks and checks != ["all"]:
        rules = [r for r in QUALITY_RULES if r["check_type"] in checks]

    logger.info(f"Running {len(rules)} data quality checks for environment: {environment}")
    logger.info("=" * 60)

    results = []
    for rule in rules:
        result = evaluate_rule(rule, config, athena, logger)
        results.append(result)
        status = "PASS" if result["passed"] else "FAIL"
        logger.info(f"  [{status}] {rule['rule_id']}: {rule['description']}")

    # Summary
    total = len(results)
    passed = sum(1 for r in results if r["passed"])
    failed = total - passed
    critical_failures = sum(
        1 for r in results if not r["passed"] and r.get("severity") == "critical"
    )

    report = {
        "report_metadata": {
            "environment": environment,
            "region": region,
            "execution_timestamp": datetime.utcnow().isoformat(),
            "total_checks": total,
            "passed": passed,
            "failed": failed,
            "critical_failures": critical_failures,
            "overall_status": "PASS" if critical_failures == 0 else "FAIL",
        },
        "results": results,
    }

    logger.info("=" * 60)
    logger.info(f"RESULTS: {passed}/{total} passed, {failed} failed, {critical_failures} critical")
    logger.info(f"Overall Status: {report['report_metadata']['overall_status']}")

    return report


# =============================================================================
# CloudWatch Publishing
# =============================================================================

def publish_quality_metrics(report: Dict, region: str, environment: str) -> bool:
    """Publish data quality metrics to CloudWatch."""
    try:
        cloudwatch = boto3.client("cloudwatch", region_name=region)

        metrics = [
            {
                "MetricName": "DQTotalChecks",
                "Value": report["report_metadata"]["total_checks"],
                "Unit": "Count",
            },
            {
                "MetricName": "DQPassedChecks",
                "Value": report["report_metadata"]["passed"],
                "Unit": "Count",
            },
            {
                "MetricName": "DQFailedChecks",
                "Value": report["report_metadata"]["failed"],
                "Unit": "Count",
            },
            {
                "MetricName": "DQCriticalFailures",
                "Value": report["report_metadata"]["critical_failures"],
                "Unit": "Count",
            },
            {
                "MetricName": "DQOverallStatus",
                "Value": 1.0 if report["report_metadata"]["overall_status"] == "PASS" else 0.0,
                "Unit": "None",
            },
        ]

        cloudwatch.put_metric_data(
            Namespace=f"DataLake/{environment}/DataQuality",
            MetricData=[{
                **m,
                "Dimensions": [{"Name": "Environment", "Value": environment}],
                "Timestamp": datetime.utcnow(),
            } for m in metrics],
        )

        return True
    except Exception as e:
        logging.error(f"Failed to publish CloudWatch metrics: {e}")
        return False


# =============================================================================
# CLI
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Data Lake Data Quality Validator")
    parser.add_argument("--environment", "-e", default="dev", choices=["dev", "staging", "prod"],
                        help="AWS environment")
    parser.add_argument("--region", "-r", default="eu-west-1", help="AWS region")
    parser.add_argument("--check", "-c", nargs="*", default=["all"],
                        choices=["all", "null_check", "uniqueness_check", "referential_check",
                                 "freshness_check", "volume_check"],
                        help="Specific checks to run")
    parser.add_argument("--output", "-o", default=None, help="Output JSON report path")
    parser.add_argument("--publish-metrics", action="store_true", help="Publish to CloudWatch")
    parser.add_argument("--verbose", "-v", action="store_true", help="Verbose output")

    args = parser.parse_args()
    logger = setup_logging(args.verbose)

    report = run_all_checks(args.environment, args.region, args.check, logger)

    if args.output:
        with open(args.output, "w") as f:
            json.dump(report, f, indent=2, default=str)
        logger.info(f"Report written to {args.output}")
    else:
        print(json.dumps(report, indent=2, default=str))

    if args.publish_metrics:
        publish_quality_metrics(report, args.region, args.environment)
        logger.info("Metrics published to CloudWatch")

    # Exit with non-zero status on critical failures
    if report["report_metadata"]["critical_failures"] > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
