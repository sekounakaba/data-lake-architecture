# =============================================================================
# Data Lake Architecture — Makefile
# Author: Sekouna KABA
# Description: Convenience commands for the data lake project lifecycle.
# =============================================================================

.PHONY: help terraform-init terraform-plan terraform-apply terraform-destroy \
        dbt-deps dbt-debug dbt-run dbt-test dbt-docs dbt-freshness \
        glue-deploy quality catalog deploy-all monitor

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------

ENVIRONMENT ?= dev
REGION ?= eu-west-1
TF_VAR_file ?= terraform.tfvars

# Colors
GREEN  = \033[0;32m
YELLOW = \033[0;33m
BLUE   = \033[0;34m
NC     = \033[0m

# -----------------------------------------------------------------------------
# Default
# -----------------------------------------------------------------------------

help: ## Display this help message
	@echo ""
	@echo "$(BLUE)Data Lake Architecture — Available Commands$(NC)"
	@echo "==============================================="
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; \
		     {printf "  $(GREEN)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""
	@echo "$(YELLOW)Environment: $(ENVIRONMENT) | Region: $(REGION)$(NC)"

# =============================================================================
# Terraform
# =============================================================================

terraform-init: ## Initialize Terraform backend and providers
	@echo "$(BLUE)Initializing Terraform...$(NC)"
	cd terraform && \
	terraform init -backend-config="key=data-lake-architecture/$(ENVIRONMENT)/terraform.tfstate"

terraform-plan: ## Generate Terraform execution plan
	@echo "$(BLUE)Planning Terraform changes...$(NC)"
	cd terraform && \
	terraform plan -var="environment=$(ENVIRONMENT)" -var="region=$(REGION)" -out=tfplan

terraform-apply: ## Apply Terraform changes
	@echo "$(YELLOW)Applying Terraform changes...$(NC)"
	cd terraform && \
	terraform apply -var="environment=$(ENVIRONMENT)" -var="region=$(REGION)"

terraform-destroy: ## Destroy all Terraform-managed resources
	@echo "$(YELLOW)Destroying Terraform resources...$(NC)"
	cd terraform && \
	terraform destroy -var="environment=$(ENVIRONMENT)" -var="region=$(REGION)"

terraform-output: ## Show Terraform outputs
	cd terraform && terraform output

terraform-fmt: ## Format Terraform files
	cd terraform && terraform fmt -recursive

terraform-validate: ## Validate Terraform configuration
	cd terraform && terraform validate

terraform-lint: ## Run tflint on Terraform files
	@which tflint > /dev/null 2>&1 || (echo "Install tflint: https://github.com/terraform-linters/tflint" && exit 1)
	cd terraform && tflint --init && tflint

# =============================================================================
# dbt
# =============================================================================

dbt-deps: ## Install dbt dependencies
	@echo "$(BLUE)Installing dbt dependencies...$(NC)"
	cd dbt && dbt deps

dbt-debug: ## Verify dbt connection and configuration
	@echo "$(BLUE)Debugging dbt configuration...$(NC)"
	cd dbt && dbt debug --target $(ENVIRONMENT)

dbt-run: ## Run dbt models (all)
	@echo "$(BLUE)Running dbt models...$(NC)"
	cd dbt && dbt run --target $(ENVIRONMENT) --select staging marts

dbt-run-staging: ## Run only staging models
	cd dbt && dbt run --target $(ENVIRONMENT) --select staging

dbt-run-marts: ## Run only mart models
	cd dbt && dbt run --target $(ENVIRONMENT) --select marts

dbt-run-select: ## Run selected dbt model (usage: make dbt-run-select MODEL=my_model)
	cd dbt && dbt run --target $(ENVIRONMENT) --select $(MODEL)

dbt-test: ## Run dbt tests
	@echo "$(BLUE)Running dbt tests...$(NC)"
	cd dbt && dbt test --target $(ENVIRONMENT)

dbt-docs: ## Generate dbt documentation
	@echo "$(BLUE)Generating dbt documentation...$(NC)"
	cd dbt && dbt docs generate --target $(ENVIRONMENT)

dbt-docs-serve: ## Serve dbt documentation locally
	cd dbt && dbt docs serve --target $(ENVIRONMENT)

dbt-freshness: ## Run dbt source freshness checks
	cd dbt && dbt source freshness --target $(ENVIRONMENT)

dbt-compile: ## Compile dbt models without executing
	cd dbt && dbt compile --target $(ENVIRONMENT)

# =============================================================================
# Glue
# =============================================================================

glue-deploy: ## Deploy Glue jobs to S3 artifacts bucket
	@echo "$(BLUE)Deploying Glue jobs to S3...$(NC)"
	aws s3 cp glue/jobs/ s3://$$(cd terraform && terraform output -raw artifacts_bucket_name)/glue/jobs/ --recursive
	aws s3 cp glue/scripts/ s3://$$(cd terraform && terraform output -raw artifacts_bucket_name)/glue/scripts/ --recursive
	@echo "$(GREEN)Glue jobs deployed.$(NC)"

glue-run-ingestion: ## Trigger the Glue ingestion job
	@echo "$(BLUE)Triggering Glue ingestion job...$(NC)"
	aws glue start-job-run \
		--job-name $$(cd terraform && terraform output -raw glue_ingestion_job_name)

glue-run-transformation: ## Trigger the Glue transformation job
	@echo "$(BLUE)Triggering Glue transformation job...$(NC)"
	aws glue start-job-run \
		--job-name $$(cd terraform && terraform output -raw glue_transformation_job_name)

glue-start-workflow: ## Start the full Glue ETL workflow
	aws glue start-workflow \
		--name $$(cd terraform && terraform output -raw glue_workflow_name)

glue-get-runs: ## List recent Glue job runs
	@echo "Ingestion Job Runs:" && aws glue get-job-runs --job-name $$(cd terraform && terraform output -raw glue_ingestion_job_name) --query "JobRuns[0:5].[Id,JobRunState,StartedOn,CompletedOn]" --output table 2>/dev/null || echo "Job not found"
	@echo "Transformation Job Runs:" && aws glue get-job-runs --job-name $$(cd terraform && terraform output -raw glue_transformation_job_name) --query "JobRuns[0:5].[Id,JobRunState,StartedOn,CompletedOn]" --output table 2>/dev/null || echo "Job not found"

# =============================================================================
# Data Quality & Catalog
# =============================================================================

quality: ## Run data quality validation checks
	@echo "$(BLUE)Running data quality checks...$(NC)"
	python scripts/data_quality.py --environment $(ENVIRONMENT) --region $(REGION) --publish-metrics

quality-report: ## Generate data quality report (JSON)
	python scripts/data_quality.py --environment $(ENVIRONMENT) --region $(REGION) --output dq_report_$(ENVIRONMENT).json

catalog: ## Run catalog updater (full)
	@echo "$(BLUE)Updating data catalog...$(NC)"
	python scripts/catalog_updater.py --environment $(ENVIRONMENT) --region $(REGION) --action full --output catalog_report_$(ENVIRONMENT).json

catalog-crawl: ## Run Glue crawlers only
	python scripts/catalog_updater.py --environment $(ENVIRONMENT) --region $(REGION) --action crawl

catalog-validate: ## Validate catalog tables
	python scripts/catalog_updater.py --environment $(ENVIRONMENT) --region $(REGION) --action validate

catalog-docs: ## Generate catalog documentation
	python scripts/catalog_updater.py --environment $(ENVIRONMENT) --region $(REGION) --action docs --output catalog_docs_$(ENVIRONMENT).json

# =============================================================================
# Monitoring
# =============================================================================

monitor: ## Open CloudWatch dashboard in browser
	@echo "$(BLUE)Opening CloudWatch dashboard...$(NC)"
	@open "https://$(REGION).console.aws.amazon.com/cloudwatch/home?region=$(REGION)#dashboards:name=$$(cd terraform && terraform output -raw cloudwatch_dashboard_name)" 2>/dev/null || \
	 echo "Dashboard URL: https://$(REGION).console.aws.amazon.com/cloudwatch/home?region=$(REGION)#dashboards:name=$$(cd terraform && terraform output -raw cloudwatch_dashboard_name)"

# =============================================================================
# End-to-End Pipelines
# =============================================================================

deploy-all: terraform-init terraform-plan terraform-apply glue-deploy dbt-deps ## Full deployment
	@echo "$(GREEN)Full deployment complete.$(NC)"

pipeline-ingest: glue-start-workflow ## Run full ingestion pipeline (workflow)
	@echo "$(GREEN)Ingestion pipeline started.$(NC)"

pipeline-transform: dbt-run-staging dbt-run-marts dbt-test ## Run transformation pipeline (dbt)
	@echo "$(GREEN)Transformation pipeline complete.$(NC)"

pipeline-full: glue-start-workflow sleep-60 dbt-run-staging dbt-run-marts dbt-test quality ## Run full pipeline
	@echo "$(GREEN)Full pipeline complete.$(NC)"

# =============================================================================
# Utilities
# =============================================================================

lint: terraform-fmt terraform-validate ## Lint all code
	@echo "$(GREEN)Linting complete.$(NC)"

clean: ## Clean generated files
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	rm -rf dbt/target dbt/dbt_packages
	@echo "$(GREEN)Cleaned.$(NC)"

install: ## Install Python dependencies
	pip install -r requirements.txt

sleep-60:
	@echo "Waiting 60s for Glue jobs to complete..."
	sleep 60
