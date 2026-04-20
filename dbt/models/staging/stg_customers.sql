-- =============================================================================
-- Staging Model: stg_customers
-- Author: Sekouna KABA
-- Description: Cleansed and standardized customer records from the curated zone.
--              This model applies data quality rules, standardizes formats,
--              and produces a reliable customer staging view.
-- =============================================================================

{{ config(
    materialized = 'view',
    tags = ['staging', 'customers', 'daily']
) }}

WITH source_customers AS (
    SELECT *
    FROM {{ source('curated', 'customers') }}
),

-- ===========================================================================
-- Data Quality Filtering: Remove records with null primary keys
-- ===========================================================================
filtered AS (
    SELECT
        customer_id,
        first_name,
        last_name,
        email,
        phone,
        address,
        city,
        country,
        postal_code,
        registration_date,
        segment,
        source_system,
        ingestion_timestamp,
        environment
    FROM source_customers
    WHERE customer_id IS NOT NULL
),

-- ===========================================================================
-- Cleansing & Standardization
-- ===========================================================================
cleansed AS (
    SELECT
        -- Primary Key
        TRIM(customer_id)                                                    AS customer_id,

        -- Name fields
        INITCAP(TRIM(first_name))                                            AS first_name,
        INITCAP(TRIM(last_name))                                             AS last_name,

        -- Contact information
        LOWER(TRIM(email))                                                   AS email,
        REGEXP_REPLACE(TRIM(phone), '[^0-9+\-() ]', '')                      AS phone_normalized,
        TRIM(phone)                                                          AS phone_raw,

        -- Address fields
        INITCAP(TRIM(address))                                               AS address,
        INITCAP(TRIM(city))                                                  AS city,
        UPPER(TRIM(country))                                                 AS country_iso,
        TRIM(postal_code)                                                    AS postal_code,

        -- Dates
        registration_date,

        -- Segmentation
        COALESCE(
            NULLIF(TRIM(segment), ''),
            'unassigned'
        )                                                                    AS segment,

        -- Lineage
        source_system,
        ingestion_timestamp,
        environment
    FROM filtered
),

-- ===========================================================================
-- Email Domain Extraction (useful for analytics)
-- ===========================================================================
with_email_domain AS (
    SELECT
        *,
        CASE
            WHEN email LIKE '%@gmail.com' THEN 'gmail.com'
            WHEN email LIKE '%@yahoo.com' THEN 'yahoo.com'
            WHEN email LIKE '%@outlook.com' THEN 'outlook.com'
            WHEN email LIKE '%@hotmail.com' THEN 'hotmail.com'
            WHEN email LIKE '%@protonmail.com' THEN 'protonmail.com'
            WHEN email IS NOT NULL AND email LIKE '%@%'
                THEN SPLIT_PART(email, '@', 2)
            ELSE 'unknown'
        END                                                                 AS email_domain
    FROM cleansed
)

SELECT * FROM with_email_domain
