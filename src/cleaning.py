###############################################################################
# Script Name: cleansing.py
# Objective: Applies reusable cleansing rules to HCP and product source records.
# Created by: Jai Shivani 
# Created date: 2026-12-19
# Modified date: 2026-12-19
# Modified by: Jai Shivani
# Comments: Normalizes text and assigns specification-approved defaults.
###############################################################################
# Pseudocode:
# 1. Collapse repeated whitespace and trim source text values.
# 2. Standardize HCP identifiers, names, NPI, specialty, city, territory, and tier.
# 3. Validate and lowercase email addresses; use the unknown email default if invalid.
# 4. Parse source timestamps into database-ready date-time values.
# 5. Standardize product ID, brand, therapeutic area, price, rebate, and launch date.


import pandas as pd
import re


# ==========================================
# 1. CLEAN STRING VALUES
# ==========================================

def clean_string(value):

    if pd.isna(value):
        return None

    value = str(value)

    # Remove leading and trailing spaces
    value = value.strip()

    # Replace multiple internal spaces with one space
    value = re.sub(r"\s+", " ", value)

    return value


# ==========================================
# 2. CLEAN PROVIDER NAMES
# ==========================================

def clean_name(value):

    value = clean_string(value)

    if not value:
        return "UNKNOWN"

    # Remove trailing punctuation
    value = re.sub(r"[.,;:!?]+$", "", value)

    # Convert to title case
    value = value.title()

    return value


# ==========================================
# 3. CLEAN SPECIALTY
# ==========================================

def clean_specialty(value):

    value = clean_string(value)

    if not value:
        return "GENERAL PRACTICE"

    return value.upper()


# ==========================================
# 4. CLEAN CITY
# ==========================================

def clean_city(value):

    value = clean_string(value)

    if not value:
        return "Unknown"

    return value.title()


# ==========================================
# 5. CLEAN TERRITORY
# ==========================================

def clean_territory(value):

    value = clean_string(value)

    if not value:
        return "UNASSIGNED"

    return value.upper()


# ==========================================
# 6. CLEAN TIER
# ==========================================

def clean_tier(value):

    value = clean_string(value)

    if not value:
        return "Standard"

    return value.title()


# ==========================================
# 7. VALIDATE EMAIL
# ==========================================

def clean_email(value):

    value = clean_string(value)

    if not value:
        return "not_provided@unknown.com"

    value = value.lower()

    email_pattern = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

    if not re.match(email_pattern, value):

        return "not_provided@unknown.com"

    return value


# ==========================================
# 8. CLEAN NPI
# ==========================================

def clean_npi(value):

    value = clean_string(value)

    if not value:
        return "UNKNOWN"

    return value.upper()


# ==========================================
# 9. CLEAN COMPLETE HCP DATAFRAME
# ==========================================

def clean_hcp_dataframe(df):

    df = df.copy()

    # Standardize column names
    df.columns = df.columns.str.strip().str.lower()

    # Check mandatory source columns
    required_columns = [
        "hcp_id",
        "npi",
        "full_name",
        "specialty",
        "clinic_city",
        "territory_code",
        "tier",
        "email",
        "created_date",
        "modified_date"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Clean HCP identifier
    df["hcp_id"] = (
        df["hcp_id"]
        .apply(clean_string)
        .str.upper()
    )

    # Remove records without a valid business key
    df = df[
        df["hcp_id"].notna() &
        (df["hcp_id"] != "")
    ].copy()

    # Clean individual attributes
    df["npi"] = df["npi"].apply(clean_npi)

    df["full_name"] = df["full_name"].apply(clean_name)

    df["specialty"] = df["specialty"].apply(clean_specialty)

    df["clinic_city"] = df["clinic_city"].apply(clean_city)

    df["territory_code"] = df["territory_code"].apply(clean_territory)

    df["tier"] = df["tier"].apply(clean_tier)

    df["email"] = df["email"].apply(clean_email)

    # Convert timestamps
    df["created_date"] = pd.to_datetime(
        df["created_date"],
        errors="coerce"
    )

    df["modified_date"] = pd.to_datetime(
        df["modified_date"],
        errors="coerce"
    )

    # Reject records with invalid timestamps
    df = df.dropna(
        subset=["created_date", "modified_date"]
    )

    # ======================================
    # DEDUPLICATION
    # ======================================

    # Sort by latest modification timestamp
    df = df.sort_values(
        by=["hcp_id", "modified_date"],
        ascending=[True, False]
    )

    # Keep latest record for each HCP
    df = df.drop_duplicates(
        subset=["hcp_id"],
        keep="first"
    )

    # Reset DataFrame index
    df = df.reset_index(drop=True)

    return df

#-----------------------------------------------------------------------------------------------


def clean_product_dataframe(df):

    df = df.copy()

    # Standardize column names
    df.columns = df.columns.str.strip().str.lower()

    required_columns = [
        "product_id",
        "brand_name",
        "therapeutic_area",
        "unit_price",
        "rebate_pct",
        "launch_date"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing product columns: {missing_columns}"
        )

    # Clean product ID
    df["product_id"] = (
        df["product_id"]
        .apply(clean_string)
        .str.upper()
    )

    # Clean brand name
    df["brand_name"] = (
        df["brand_name"]
        .apply(clean_string)
        .str.title()
    )

    # Clean therapeutic area
    df["therapeutic_area"] = (
        df["therapeutic_area"]
        .apply(clean_string)
        .str.upper()
    )

    # Convert price into numeric
    df["unit_price"] = pd.to_numeric(
        df["unit_price"],
        errors="coerce"
    )

    # NULL rebate becomes zero
    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"],
        errors="coerce"
    ).fillna(0.00)

    # Validate price and rebate
    if (
        df["unit_price"].isna().any()
        or (df["unit_price"] <= 0).any()
    ):
        raise ValueError("Invalid product unit price.")

    if (
        (df["rebate_pct"] < 0).any()
        or (df["rebate_pct"] > 100).any()
    ):
        raise ValueError("Invalid product rebate percentage.")

    # Convert launch date
    df["launch_date"] = pd.to_datetime(
        df["launch_date"],
        errors="coerce"
    )

    if df["launch_date"].isna().any():
        raise ValueError("Invalid product launch date.")

    # Derive launch year
    df["launch_year"] = (
        df["launch_date"].dt.year
    )

    # Remove duplicate product IDs
    df = df.drop_duplicates(
        subset=["product_id"],
        keep="last"
    )

    return df.reset_index(drop=True)
