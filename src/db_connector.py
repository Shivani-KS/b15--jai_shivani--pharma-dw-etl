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

import mysql.connector
import configparser
from pathlib import Path


# Project root directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Read configuration
config = configparser.ConfigParser()

config_path = BASE_DIR / "config.ini"
config.read(config_path)


def create_connection():

    connection = None

    try:

        connection = mysql.connector.connect(

            host=config["DATABASE"]["host"],
            port=int(config["DATABASE"]["port"]),
            database=config["DATABASE"]["database"],
            user=config["DATABASE"]["user"],
            password=config["DATABASE"]["password"]

        )

        if connection.is_connected():

            print("Successfully connected to MySQL database.")

        return connection

    except mysql.connector.Error as error:

        print(f"Database connection failed: {error}")

        if connection and connection.is_connected():
            connection.close()

        raise
