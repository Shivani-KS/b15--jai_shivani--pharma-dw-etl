
USE pharma_territory_dw;

-- ==========================================
-- 1. INSERT UNKNOWN HCP RECORD
-- ==========================================

INSERT INTO Dim_HCP (

    hcp_sk,
    hcp_id,
    npi,
    full_name,
    specialty,
    clinic_city,
    territory_code,
    tier,
    email,
    eff_start_date,
    eff_end_date,
    is_current,
    created_date,
    modified_date

)
VALUES (

    -1,
    'UNKNOWN',
    'UNKNOWN',
    'UNKNOWN',
    'GENERAL PRACTICE',
    'Unknown',
    'UNASSIGNED',
    'Standard',
    'not_provided@unknown.com',

    '1900-01-01 00:00:00',
    '9999-12-31 23:59:59',

    TRUE,

    '1900-01-01 00:00:00',
    '1900-01-01 00:00:00'

);


-- ==========================================
-- 2. INITIALIZE WATERMARK
-- ==========================================

INSERT INTO control_table (

    table_id,
    max_created_date,
    max_modified_date

)
VALUES (

    'Dim_HCP',
    '1900-01-01 00:00:00',
    '1900-01-01 00:00:00'

);
