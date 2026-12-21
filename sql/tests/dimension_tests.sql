-- Dimension Testing – Dim_HCP

-- Test D-1: Row Count Test

SELECT
    COUNT(*) AS total_records,
    SUM(
        CASE
            WHEN hcp_id <> 'UNKNOWN' THEN 1
            ELSE 0
        END
    ) AS actual_hcp_records,
    SUM(
        CASE
            WHEN hcp_id = 'UNKNOWN' THEN 1
            ELSE 0
        END
    ) AS unknown_records
FROM Dim_HCP;


-- Test D-2: GROUP BY Test

SELECT
    territory_code,
    is_current,
    COUNT(*) AS total_records
FROM Dim_HCP
WHERE hcp_id <> 'UNKNOWN'
GROUP BY
    territory_code,
    is_current
ORDER BY
    territory_code,
    is_current;


-- Test D-3: Distinct Active Keys Test

SELECT
    COUNT(*) AS active_records,
    COUNT(DISTINCT hcp_id) AS distinct_active_hcps
FROM Dim_HCP
WHERE is_current = TRUE
AND hcp_id <> 'UNKNOWN';


SELECT
    hcp_id,
    COUNT(*) AS active_count
FROM Dim_HCP
WHERE is_current = TRUE
AND hcp_id <> 'UNKNOWN'
GROUP BY hcp_id
HAVING COUNT(*) > 1;


-- Test D-4: Random Record Spot Check

SELECT
    hcp_id,
    full_name,
    specialty,
    clinic_city,
    territory_code,
    tier,
    email
FROM Dim_HCP
WHERE hcp_id IN (
    'HCP-001',
    'HCP-002',
    'HCP-004',
    'HCP-007'
)
AND is_current = TRUE
ORDER BY hcp_id;



-- Test D-5: Column-Level NULL and Format Check

SELECT
    SUM(hcp_id IS NULL OR TRIM(hcp_id) = '') AS null_hcp_id,
    SUM(full_name IS NULL OR TRIM(full_name) = '') AS null_names,
    SUM(specialty IS NULL OR TRIM(specialty) = '') AS null_specialty,
    SUM(territory_code IS NULL OR TRIM(territory_code) = '') AS null_territory,
    SUM(tier IS NULL OR TRIM(tier) = '') AS null_tier,
    SUM(email IS NULL OR TRIM(email) = '') AS null_email
FROM Dim_HCP;

-- B. HCP email format check

SELECT
    hcp_id,
    email
FROM Dim_HCP
WHERE email NOT REGEXP
'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$';

-- C. Product NULL check

SELECT
    SUM(product_id IS NULL) AS null_product_id,
    SUM(brand_name IS NULL) AS null_brand,
    SUM(therapeutic_area IS NULL) AS null_therapeutic_area,
    SUM(unit_price IS NULL OR unit_price <= 0) AS invalid_price,
    SUM(rebate_pct IS NULL) AS null_rebate,
    SUM(launch_date IS NULL) AS null_launch_date
FROM Dim_Product;

