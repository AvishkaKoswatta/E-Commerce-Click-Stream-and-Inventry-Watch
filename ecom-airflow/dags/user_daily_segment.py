# type: ignore
import psycopg2
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

from dotenv import load_dotenv
import os

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}


def extract_transform(cursor):

    query = """
    SELECT 
        user_id,
        COUNT(CASE WHEN event_type = 'view' THEN 1 END) AS views,
        COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
        CASE 
            WHEN COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) > 0 
                THEN 'Buyer'
            ELSE 'Window Shopper'
        END AS segment
    FROM user_events
    WHERE event_time::date = CURRENT_DATE
    GROUP BY user_id;
    """

    cursor.execute(query)
    return cursor.fetchall()


def load_segments(cursor, rows):

    insert_query = """
    INSERT INTO user_segments_daily (
        run_date, user_id, views, purchases, segment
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
        (today, r[0], r[1], r[2], r[3])
        for r in rows
    ]

    cursor.executemany(insert_query, data)


def generate_report(cursor):

    
    query = """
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

    cursor.execute(query)
    top_products = cursor.fetchall()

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


    date_str = datetime.today().strftime("%Y-%m-%d")

    report_dir = "/home/avishka/data/projects/ecom-user-track/reports"
    os.makedirs(report_dir, exist_ok=True)

    report_path = f"{report_dir}/daily_report_{date_str}.txt"


    with open(report_path, "w") as f:
        f.write(f"Daily Report - {date_str}\n\n")

        f.write("Top 5 Products:\n")
        for p in top_products:
            f.write(f"Product {p[0]} - {p[1]} views\n")

        f.write("\nUser Segments:\n")
        for s in segments:
            f.write(f"{s[0]}: {s[1]} users\n")

    print(f"Report saved at: {report_path}")


def run_etl():

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    try:
        rows = extract_transform(cursor)
        load_segments(cursor, rows)
        generate_report(cursor)

        conn.commit()
        print("ETL completed successfully")

    except Exception as e:
        conn.rollback()
        print(f"ETL Failed: {e}")

    finally:
        cursor.close()
        conn.close()


default_args = {
    'owner': 'avishka',
    'start_date': datetime(2026, 5, 1),
    'retries': 1
}

dag = DAG(
    'ecom_daily_user_segmentation',
    default_args=default_args,
    schedule='@daily',
    catchup=False
)

run_etl_task = PythonOperator(
    task_id='run_daily_segmentation',
    python_callable=run_etl,
    dag=dag
)



run_etl_task



