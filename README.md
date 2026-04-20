# Data Lake Architecture

> Architecture de Data Lake multi-zone (raw/curated/analytics) avec gouvernance des données, catalogue automatisé via dbt et requêtes Athena. Infrastructure as Code (Terraform), Glue ETL jobs et monitoring CloudWatch.

## Architecture Multi-Zone

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                        DATA LAKE ARCHITECTURE — AWS                             │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                 │
│   ┌──────────┐    ┌──────────────────────────────────────────────────────┐     │
│   │  Sources  │    │              LANDING ZONE (s3://raw/)               │     │
│   │  ──────── │    │  ┌─────────┐ ┌─────────┐ ┌──────────┐             │     │
│   │  RDBMS    │───▶│  │ JSON    │ │ CSV     │ │ Parquet  │  ...         │     │
│   │  APIs     │    │  │ events/ │ │ data/   │ │ logs/    │             │     │
│   │  SaaS     │    │  └─────────┘ └─────────┘ └──────────┘             │     │
│   │  IoT      │    └──────────────┬─────────────────────────────────────┘     │
│   │  Streams  │                   │ Glue Crawler / Custom Catalog              │
│   └──────────┘                   ▼                                            │
│                     ┌─────────────────────────────────────────────────────┐    │
│                     │          CURATED ZONE (s3://curated/)               │    │
│                     │  ┌──────────────┐  ┌───────────────────┐           │    │
│                     │  │ Delta Tables  │  │ Partitioned       │           │    │
│                     │  │ — customers   │  │ Parquet Columns   │           │    │
│                     │  │ — orders      │  │ (year/month/day)  │           │    │
│                     │  │ — products    │  │                   │           │    │
│                     │  └──────┬───────┘  └─────────┬─────────┘           │    │
│                     └─────────┼────────────────────┼─────────────────────┘    │
│                               │  dbt Transformations  │                        │
│                               ▼                     │                        │
│                     ┌─────────────────────────────────────────────────────┐    │
│                     │         ANALYTICS ZONE (s3://analytics/)            │    │
│                     │  ┌──────────────┐  ┌───────────────────┐           │    │
│                     │  │ Fact Tables   │  │ Dimension Tables  │           │    │
│                     │  │ — fct_orders  │  │ — dim_customers  │           │    │
│                     │  │ — fct_revenue │  │ — dim_products   │           │    │
│                     │  └──────┬───────┘  └───────────────────┘           │    │
│                     └─────────┼──────────────────────────────────────────┘    │
│                               │ Athena Federation                              │
│                               ▼                                                │
│   ┌──────────────────────────────────────────────────────────────────────┐   │
│   │                     CONSUMPTION LAYER                                │   │
│   │  ┌──────────┐  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐  │   │
│   │  │ Amazon   │  │ AWS          │  │ BI Tools     │  │ QuickSight  │  │   │
│   │  │ Athena   │  │ Redshift     │  │ (Tableau/    │  │ Dashboards  │  │   │
│   │  │ Queries  │  │ Spectrum     │  │  PowerBI)    │  │             │  │   │
│   │  └──────────┘  └──────────────┘  └──────────────┘  └─────────────┘  │   │
│   └──────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│   ┌──────────────────────────────────────────────────────────────────────┐   │
│   │                     GOVERNANCE & OPERATIONS                          │   │
│   │  ┌────────────┐ ┌────────────┐ ┌──────────────┐ ┌───────────────┐   │   │
│   │  │ Glue Data  │ │ CloudWatch │ │ KMS          │ │ IAM Policies  │   │   │
│   │  │ Catalog    │ │ Alarms     │ │ Encryption   │ │ & Roles       │   │   │
│   │  └────────────┘ └────────────┘ └──────────────┘ └───────────────┘   │   │
│   └──────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Tech Stack

| Composant | Technologie | Rôle |
|---|---|---|
| **Stockage** | AWS S3 | Data Lake multi-zone (Raw, Curated, Analytics) |
| **Orchestration ETL** | AWS Glue | Jobs Spark pour ingestion et transformation |
| **Requêtes** | Amazon Athena | SQL serverless sur les données du lake |
| **Transformation** | dbt (data build tool) | Modélisation analytique et documentation |
| **IaC** | Terraform | Provisioning et gestion d'infrastructure |
| **Format** | Delta Lake | ACID transactions, time travel, schema evolution |
| **Chiffrement** | AWS KMS | Encryption at-rest et in-transit |
| **Monitoring** | CloudWatch | Métriques, alarmes et dashboards |

## Fonctionnalités

- **Architecture multi-zone** : Landing (raw), Curated (nettoyé/enrichi), Analytics (optimisé pour la consommation)
- **Ingestion Glue ETL** : Jobs Spark distribué pour le traitement de volumes massifs
- **Transformation dbt** : Modèles staging → marts avec tests de qualité intégrés
- **Catalogue automatisé** : Glue Data Catalog maintenu par crawlers et custom updaters
- **Partitionnement intelligent** : Optimisation Athena par partitionnement year/month/day
- **Chiffrement KMS** : Encryption AES-256 pour toutes les données au repos
- **Monitoring CloudWatch** : Dashboards temps réel, alarmes sur les jobs Glue et la qualité des données
- **Infrastructure as Code** : Tout le provisioning via Terraform (reproductible, versionné)
- **Gouvernance** : IAM least-privilege, S3 bucket policies, lifecycle policies
- **Format Delta Lake** : Transactions ACID, time travel, merge/upsert support

## Structure du Projet

```
data-lake-architecture/
├── terraform/                    # Infrastructure as Code
│   ├── main.tf                   # Ressources AWS principales
│   ├── variables.tf              # Variables Terraform
│   └── outputs.tf                # Sorties Terraform
├── glue/                         # AWS Glue ETL Jobs
│   ├── jobs/
│   │   ├── ingestion_job.py      # Ingestion raw → curated
│   │   └── transformation_job.py # Transformation curated → analytics
│   └── scripts/
│       └── glue_utils.py         # Utilitaires partagés
├── athena/                       # Requêtes Athena
│   └── queries/
│       ├── create_tables.sql     # DDL avec partitionnement
│       └── analytics_queries.sql # Requêtes métier
├── dbt/                          # dbt Models
│   ├── models/
│   │   ├── staging/              # Modèles staging
│   │   │   ├── stg_customers.sql
│   │   │   └── stg_orders.sql
│   │   └── marts/                # Modèles analytiques
│   │       ├── fct_orders_enriched.sql
│   │       └── dim_customers.sql
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── profiles/
│   │   └── profiles.yml
│   └── dbt_project.yml
├── monitoring/
│   └── cloudwatch_dashboards.json
├── scripts/
│   ├── data_quality.py           # Validation qualité des données
│   └── catalog_updater.py        # Mise à jour catalogue automatisée
├── docs/
│   └── architecture.md           # Documentation détaillée
├── Makefile                      # Commandes de convenience
├── requirements.txt              # Dépendances Python
├── .gitignore
└── README.md
```

## Installation

### Prérequis

- AWS CLI v2 avec credentials configurés (`aws configure`)
- Terraform >= 1.5.0
- Python >= 3.9
- dbt-core >= 1.7.0
- Make (optionnel)

### Déploiement Infrastructure

```bash
# 1. Cloner le dépôt
git clone https://github.com/sekounakaba/data-lake-architecture.git
cd data-lake-architecture

# 2. Initialiser Terraform
cd terraform
terraform init

# 3. Passer en revue le plan
terraform plan -var="environment=dev" -var="region=eu-west-1"

# 4. Appliquer l'infrastructure
terraform apply -var="environment=dev" -var="region=eu-west-1"

# 5. Détruire (si nécessaire)
terraform destroy -var="environment=dev" -var="region=eu-west-1"
```

### Déploiement dbt

```bash
# Installer dbt et dépendances
pip install -r requirements.txt

# Configurer le profil AWS pour dbt
export AWS_PROFILE=your-aws-profile

# Lancer les modèles dbt
cd dbt
dbt debug                    # Vérifier la connexion
dbt run --target dev         # Exécuter les modèles
dbt test --target dev        # Lancer les tests
dbt docs generate --target dev  # Générer la documentation
```

### Utilisation du Makefile

```bash
make help                    # Afficher toutes les commandes
make terraform-init          # Initialiser Terraform
make terraform-plan          # Plan Terraform
make terraform-apply         # Appliquer l'infrastructure
make dbt-run                 # Exécuter dbt
make dbt-test                # Tester dbt
make data-quality            # Lancer la validation qualité
make update-catalog          # Mettre à jour le catalogue
```

## Variables d'Environnement

| Variable | Description | Exemple |
|---|---|---|
| `AWS_REGION` | Région AWS | `eu-west-1` |
| `ENVIRONMENT` | Environnement | `dev` / `staging` / `prod` |
| `AWS_PROFILE` | Profil AWS CLI | `data-lake-admin` |
| `DBT_TARGET` | Cible dbt | `dev` |

## Workflow de Données

1. **Ingestion** : Les données sources arrivent dans la zone **Raw** (S3) via Kinesis Firehose, S3 Events ou Glue Crawler
2. **Curation** : Un job Glue Spark lit la zone Raw, valide le schéma, nettoie et écrit en **Parquet/Delta** dans la zone Curated
3. **Transformation** : dbt exécute les modèles SQL via Athena, produisant les tables **staging** et **marts** dans la zone Analytics
4. **Consommation** : Les analystes interrogent les données via Athena, QuickSight ou tout client BI connecté

## Licence

© 2024 Sekouna KABA - [DataSphere Innovation](https://datasphereinnovation.fr). Voir le fichier [LICENSE](LICENSE) pour plus de détails.

## Auteur

**Sekouna KABA** — Data Engineer & Architect
