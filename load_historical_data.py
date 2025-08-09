#!/usr/bin/env python3
"""
Load historical Bitcoin data from CSV into the database.
This allows the Prophet model to start making predictions immediately.
"""

import os
import sys
from datetime import datetime

import pandas as pd
import psycopg2


# ──────────────────────────────────────────────────────────────────────────
# 🔐 1.  Helpers for cleaning CSV values
# ──────────────────────────────────────────────────────────────────────────
def clean_price_value(value):
    """Remove commas and convert price strings to float."""
    if pd.isna(value):
        return None
    return float(str(value).replace(',', ''))


def clean_volume_value(value):
    """Convert K / M suffixed volumes (e.g., 1.2M → 1_200_000)."""
    if pd.isna(value):
        return 0.0
    value_str = str(value).replace(',', '')
    if value_str.endswith('K'):
        return float(value_str[:-1]) * 1_000
    if value_str.endswith('M'):
        return float(value_str[:-1]) * 1_000_000
    return float(value_str)


def parse_date(date_str):
    """Parse date in MM/DD/YYYY format → datetime.date object."""
    return datetime.strptime(date_str, '%m/%d/%Y').date()


# ──────────────────────────────────────────────────────────────────────────
# 🔐 2.  Load data
# ──────────────────────────────────────────────────────────────────────────
def load_historical_data(csv_file_path: str) -> bool:
    """Load historical Bitcoin data from CSV into PostgreSQL."""

    # --- 2.1 Grab the DB password from an environment variable ONLY ---
    try:
        db_password = os.environ['POSTGRES_PASSWORD']  # KeyError if missing
    except KeyError:
        sys.exit(
            "❌  POSTGRES_PASSWORD environment variable is not set.\n"
            "    Refusing to start without a database password."
        )

    db_params = {
        'host': 'localhost',
        'port': 5432,
        'database': 'postgres',
        'user': 'btc_app',
        'password': db_password,
        'sslmode': 'require',  # use TLS for the connection
    }

    try:
        # 2.2 Read CSV
        print(f"Reading CSV file: {csv_file_path}")
        df = pd.read_csv(csv_file_path)

        # Strip BOM, if any
        if df.columns[0].startswith('\ufeff'):
            df.columns = [df.columns[0].replace('\ufeff', '')] + list(df.columns[1:])

        print(f"Loaded {len(df)} records from CSV")
        print(f"Columns: {list(df.columns)}")

        # 2.3 Clean / transform
        print("Cleaning and transforming data…")
        df['Open_Clean'] = df['Open'].apply(clean_price_value)
        df['High_Clean'] = df['High'].apply(clean_price_value)
        df['Low_Clean'] = df['Low'].apply(clean_price_value)
        df['Price_Clean'] = df['Price'].apply(clean_price_value)   # Close price
        df['Volume_Clean'] = df['Vol.'].apply(clean_volume_value)
        df['Date_Clean'] = df['Date'].apply(parse_date)

        # 2.4 Connect and insert
        print("Connecting to database…")
        with psycopg2.connect(**db_params) as conn, conn.cursor() as cursor:

            print("Inserting historical data…")
            inserted_count, updated_count = 0, 0

            for _, row in df.iterrows():
                try:
                    cursor.execute(
                        """
                        INSERT INTO btc_price_cache
                            (date, open_price, high_price, low_price,
                             close_price, volume, market_cap, api_fetched_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (date) DO UPDATE SET
                            open_price   = EXCLUDED.open_price,
                            high_price   = EXCLUDED.high_price,
                            low_price    = EXCLUDED.low_price,
                            close_price  = EXCLUDED.close_price,
                            volume       = EXCLUDED.volume,
                            api_fetched_at = EXCLUDED.api_fetched_at;
                        """,
                        (
                            row['Date_Clean'],
                            row['Open_Clean'],
                            row['High_Clean'],
                            row['Low_Clean'],
                            row['Price_Clean'],
                            row['Volume_Clean'],
                            0.0,                     # market_cap not in CSV
                            datetime.now(),          # mark as historical load
                        ),
                    )
                    if cursor.rowcount == 1:
                        inserted_count += 1
                    else:
                        updated_count += 1
                except Exception as err:
                    print(f"⚠️  Skipping {row['Date']}: {err}")

            conn.commit()
            print("✅  Historical data load complete!")
            print(f"   📊 Records inserted: {inserted_count}")
            print(f"   🔄 Records updated:  {updated_count}")
            print(f"   📅 Date range: {df['Date_Clean'].min()} → {df['Date_Clean'].max()}")

            cursor.execute("SELECT COUNT(*) FROM btc_price_cache")
            total = cursor.fetchone()[0]
            print(f"   💾 Total records now in database: {total}")

        return True

    except Exception as err:
        print(f"❌  Error loading historical data: {err}")
        return False


# ──────────────────────────────────────────────────────────────────────────
# 🔐 3.  CLI entry-point
# ──────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    csv_file = "/home/edom/Downloads/Bitcoin Historical Data.csv"

    if not os.path.exists(csv_file):
        sys.exit(f"❌  CSV file not found: {csv_file}")

    if load_historical_data(csv_file):
        print("\n🚀 Historical data loaded successfully!")
        print("🔄 Restart the model service so Prophet sees the new data:")
        print("   docker compose restart model-service")
    else:
        sys.exit("\n❌ Failed to load historical data")