
from src.db_connector import create_connection

connection = None

try:

    connection = create_connection()

    cursor = connection.cursor()

    cursor.execute("SELECT DATABASE();")

    result = cursor.fetchone()

    print("Connected database:", result[0])

    cursor.close()

except Exception as error:

    print("Connection test failed:", error)

finally:

    if connection and connection.is_connected():

        connection.close()

        print("Database connection closed.")

#---------------------------------------------------------------------------------------


import pandas as pd

from src.cleaning import clean_hcp_dataframe


# Read Day 1 source file
df = pd.read_csv(
    "data/source/src_hcp_master_day1.csv"
)

print("\nOriginal record count:", len(df))


# Apply cleansing
cleaned_df = clean_hcp_dataframe(df)


print("\nCleaned record count:", len(cleaned_df))


# Display cleaned records
print("\nCleaned HCP Data:")

print(
    cleaned_df[
        [
            "hcp_id",
            "full_name",
            "specialty",
            "clinic_city",
            "territory_code",
            "tier",
            "email"
        ]
    ].to_string(index=False)
)


# Verify duplicate removal
print(
    "\nDuplicate HCP records:",
    cleaned_df["hcp_id"].duplicated().sum()
)
