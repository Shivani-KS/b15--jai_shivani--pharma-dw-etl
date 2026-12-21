
USE pharma_territory_dw;

-- ==========================================
-- 1. DIMENSION: HCP
-- ==========================================

CREATE TABLE IF NOT EXISTS Dim_HCP (

    hcp_sk INT NOT NULL AUTO_INCREMENT,
    hcp_id VARCHAR(20) NOT NULL,
    npi VARCHAR(15) NOT NULL,
    full_name VARCHAR(100) NOT NULL,
    specialty VARCHAR(50) NOT NULL,
    clinic_city VARCHAR(50) NOT NULL,
    territory_code VARCHAR(20) NOT NULL,
    tier VARCHAR(20) NOT NULL,
    email VARCHAR(100) NOT NULL,

    eff_start_date DATETIME NOT NULL,
    eff_end_date DATETIME NOT NULL,
    is_current BOOLEAN NOT NULL,

    created_date DATETIME NOT NULL,
    modified_date DATETIME NOT NULL,

    PRIMARY KEY (hcp_sk),

    INDEX idx_hcp_id (hcp_id),
    INDEX idx_hcp_current (hcp_id, is_current),

    CONSTRAINT chk_hcp_dates
        CHECK (eff_start_date <= eff_end_date)

) ENGINE=InnoDB;


-- ==========================================
-- 2. DIMENSION: PRODUCT
-- ==========================================

CREATE TABLE IF NOT EXISTS Dim_Product (

    product_sk INT NOT NULL AUTO_INCREMENT,
    product_id VARCHAR(20) NOT NULL,
    brand_name VARCHAR(100) NOT NULL,
    therapeutic_area VARCHAR(50) NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    rebate_pct DECIMAL(5,2) NOT NULL DEFAULT 0.00,
    launch_date DATE NOT NULL,
    launch_year INT NOT NULL,

    PRIMARY KEY (product_sk),
    UNIQUE KEY uk_product_id (product_id),

    CONSTRAINT chk_product_price
        CHECK (unit_price > 0),

    CONSTRAINT chk_rebate
        CHECK (rebate_pct >= 0 AND rebate_pct <= 100)

) ENGINE=InnoDB;


-- ==========================================
-- 3. FACT TABLE: RX SALES
-- ==========================================

CREATE TABLE IF NOT EXISTS Fact_Rx_Sales (

    rx_id VARCHAR(20) NOT NULL,
    rx_date DATE NOT NULL,

    hcp_sk INT NOT NULL,
    product_sk INT NOT NULL,

    trx_qty INT NOT NULL,
    nrx_qty INT NOT NULL,

    gross_sales_amt DECIMAL(12,2) NOT NULL,
    discount_amt DECIMAL(12,2) NOT NULL,
    net_sales_amt DECIMAL(12,2) NOT NULL,

    nrx_pct DECIMAL(5,2) NOT NULL,

    PRIMARY KEY (rx_id),

    INDEX idx_fact_hcp (hcp_sk),
    INDEX idx_fact_product (product_sk),
    INDEX idx_fact_date (rx_date),

    CONSTRAINT fk_fact_hcp
        FOREIGN KEY (hcp_sk)
        REFERENCES Dim_HCP(hcp_sk),

    CONSTRAINT fk_fact_product
        FOREIGN KEY (product_sk)
        REFERENCES Dim_Product(product_sk),

    CONSTRAINT chk_trx_qty
        CHECK (trx_qty > 0),

    CONSTRAINT chk_nrx_qty
        CHECK (nrx_qty >= 0 AND nrx_qty <= trx_qty)

) ENGINE=InnoDB;


-- ==========================================
-- 4. CONTROL TABLE: WATERMARK TRACKER
-- ==========================================

CREATE TABLE IF NOT EXISTS control_table (

    table_id VARCHAR(50) NOT NULL,

    max_created_date DATETIME NOT NULL,
    max_modified_date DATETIME NOT NULL,

    PRIMARY KEY (table_id)

) ENGINE=InnoDB;
