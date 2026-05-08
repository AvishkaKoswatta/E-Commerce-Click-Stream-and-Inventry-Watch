# type: ignore

import psycopg2
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv
import os

# -------------------------------
# LOAD ENV VARIABLES
# -------------------------------
load_dotenv()

# -------------------------------
# DB CONFIG
# -------------------------------
DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}

# -------------------------------
# PRODUCT CATEGORY MAP
# (Electronics sub-categories)
# -------------------------------
PRODUCT_CATEGORY_MAP = {
    1: "Audio",
    2: "Laptops",
    3: "Wearables",
    4: "Cameras",
    5: "Phones",
    6: "Cables",
    7: "Cables",
    8: "TV",
    9: "Radio",
    10: "Radio",
    11: "Phones",
    12: "Batteries",
    13: "Cameras",
    14: "Cables",
    15: "Cameras",
    16: "Laptops"

}

# -------------------------------
# EXTRACT + TRANSFORM
# -------------------------------
def extract_transform(cursor):

    query = """
    SELECT 
        user_id,

        COUNT(
            CASE 
                WHEN event_type = 'view' 
                THEN 1 
            END
        ) AS views,

        COUNT(
            CASE 
                WHEN event_type = 'purchase' 
                THEN 1 
            END
        ) AS purchases,

        CASE 
            WHEN COUNT(
                CASE 
                    WHEN event_type = 'purchase' 
                    THEN 1 
                END
            ) > 0 
            THEN 'Buyer'

            ELSE 'Window Shopper'
        END AS segment

    FROM user_events

    WHERE event_time::date = CURRENT_DATE

    GROUP BY user_id;
    """

    cursor.execute(query)

    return cursor.fetchall()


# -------------------------------
# LOAD USER SEGMENTS
# -------------------------------
def load_segments(cursor, rows):

    insert_query = """
    INSERT INTO user_segments_daily (
        run_date,
        user_id,
        views,
        purchases,
        segment
    )
    VALUES (%s, %s, %s, %s, %s)

    ON CONFLICT (run_date, user_id)

    DO UPDATE SET
        views = EXCLUDED.views,
        purchases = EXCLUDED.purchases,
        segment = EXCLUDED.segment;
    """

    today = datetime.today().date()

    data = [
        (
            today,
            r[0],
            r[1],
            r[2],
            r[3]
        )
        for r in rows
    ]

    cursor.executemany(insert_query, data)


# -------------------------------
# CATEGORY CONVERSION ANALYSIS
# -------------------------------
def get_category_conversion(cursor):

    query = """
    SELECT 
        product_id,

        COUNT(
            CASE 
                WHEN event_type = 'view' 
                THEN 1 
            END
        ) AS views,

        COUNT(
            CASE 
                WHEN event_type = 'purchase' 
                THEN 1 
            END
        ) AS purchases

    FROM user_events

    WHERE event_time::date = CURRENT_DATE

    GROUP BY product_id;
    """

    cursor.execute(query)

    rows = cursor.fetchall()

    category_stats = {}

    for product_id, views, purchases in rows:

        category = PRODUCT_CATEGORY_MAP.get(
            product_id,
            "Other"
        )

        if category not in category_stats:

            category_stats[category] = {
                "views": 0,
                "purchases": 0
            }

        category_stats[category]["views"] += views
        category_stats[category]["purchases"] += purchases

    result = []

    for cat, data in category_stats.items():

        views = data["views"]
        purchases = data["purchases"]

        conversion = (
            (purchases / views) * 100
            if views > 0
            else 0
        )

        result.append(
            (
                cat,
                views,
                purchases,
                conversion
            )
        )

    return result


# -------------------------------
# REPORT GENERATION
# -------------------------------
def generate_report(cursor):

    # -----------------------------
    # TOP PRODUCTS
    # -----------------------------
    top_products_query = """
    SELECT 
        product_id,
        COUNT(*) AS views

    FROM user_events

    WHERE event_type = 'view'
      AND event_time::date = CURRENT_DATE

    GROUP BY product_id

    ORDER BY views DESC

    LIMIT 5;
    """

    cursor.execute(top_products_query)

    top_products = cursor.fetchall()

    # -----------------------------
    # USER SEGMENTS
    # -----------------------------
    summary_query = """
    SELECT 
        segment,
        COUNT(*)

    FROM user_segments_daily

    WHERE run_date = CURRENT_DATE

    GROUP BY segment;
    """

    cursor.execute(summary_query)

    segments = cursor.fetchall()

    # -----------------------------
    # CATEGORY CONVERSION TABLE
    # -----------------------------
    category_data = get_category_conversion(cursor)

    # -----------------------------
    # REPORT FILE
    # -----------------------------
    date_str = datetime.today().strftime("%Y-%m-%d")

    report_dir = "/home/avishka/data/projects/ecom-user-track/reports"

    os.makedirs(report_dir, exist_ok=True)

    report_path = (
        f"{report_dir}/daily_report_{date_str}.txt"
    )

    # -----------------------------
    # WRITE REPORT
    # -----------------------------
    with open(report_path, "w") as f:

        f.write("=" * 70 + "\n")
        f.write(
            f"DAILY E-COMMERCE REPORT - {date_str}\n"
        )
        f.write("=" * 70 + "\n\n")

        # -------------------------
        # TOP PRODUCTS
        # -------------------------
        f.write("TOP 5 PRODUCTS\n")
        f.write("-" * 70 + "\n")

        for p in top_products:

            category = PRODUCT_CATEGORY_MAP.get(
                p[0],
                "Other"
            )

            f.write(
                f"Product ID: {p[0]:<5}"
                f"Category: {category:<20}"
                f"Views: {p[1]}\n"
            )

        # -------------------------
        # USER SEGMENTS
        # -------------------------
        f.write("\n")
        f.write("USER SEGMENTS\n")
        f.write("-" * 70 + "\n")

        for s in segments:

            f.write(
                f"{s[0]:<25}"
                f"{s[1]} users\n"
            )

        # -------------------------
        # CONVERSION RATE TABLE
        # -------------------------
        f.write("\n")
        f.write("CATEGORY CONVERSION RATE TABLE\n")
        f.write("-" * 70 + "\n")

        header = (
            f"{'Category':<20}"
            f"{'Views':<12}"
            f"{'Purchases':<15}"
            f"{'Conversion %':<15}\n"
        )

        f.write(header)

        f.write("-" * 70 + "\n")

        for c in category_data:

            category = c[0]
            views = c[1]
            purchases = c[2]
            conversion = c[3]

            row = (
                f"{category:<20}"
                f"{views:<12}"
                f"{purchases:<15}"
                f"{conversion:.2f}%\n"
            )

            f.write(row)

    print(f"Report saved at: {report_path}")


# -------------------------------
# TASK 1 - RUN ETL
# -------------------------------
def run_etl():

    conn = psycopg2.connect(**DB_CONFIG)

    cursor = conn.cursor()

    try:

        rows = extract_transform(cursor)

        load_segments(cursor, rows)

        conn.commit()

        print("ETL completed successfully")

    except Exception as e:

        conn.rollback()

        print(f"ETL Failed: {e}")

    finally:

        cursor.close()

        conn.close()


# -------------------------------
# TASK 2 - GENERATE REPORT
# -------------------------------
def run_report():

    conn = psycopg2.connect(**DB_CONFIG)

    cursor = conn.cursor()

    try:

        generate_report(cursor)

        conn.commit()

        print("Report generated successfully")

    except Exception as e:

        conn.rollback()

        print(f"Report Failed: {e}")

    finally:

        cursor.close()

        conn.close()


# -------------------------------
# AIRFLOW DAG CONFIG
# -------------------------------
default_args = {
    "owner": "avishka",
    "start_date": datetime(2026, 5, 1),
    "retries": 1
}

dag = DAG(
    dag_id="ecom_daily_user_segmentation",
    default_args=default_args,
    schedule="@daily",
    catchup=False
)

# -------------------------------
# TASK DEFINITIONS
# -------------------------------
etl_task = PythonOperator(
    task_id="run_etl",
    python_callable=run_etl,
    dag=dag
)

report_task = PythonOperator(
    task_id="generate_report",
    python_callable=run_report,
    dag=dag
)

# -------------------------------
# TASK PIPELINE
# -------------------------------
etl_task >> report_task