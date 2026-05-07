from flask import Flask, request, jsonify, render_template
import psycopg2
from datetime import datetime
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

app = Flask(__name__)

EVENT_TYPES = ["view", "add_to_cart", "purchase"]

def get_conn():
    return psycopg2.connect(
        dbname=DB_CONFIG["dbname"],
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"]
    )

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/create_event", methods=["POST"])
def create_event():
    data = request.json

    
    if data["event_type"] not in EVENT_TYPES:
        return jsonify({"error": "Invalid event_type"}), 400

    conn = get_conn()
    cur = conn.cursor()

    try:
        cur.execute("""
            INSERT INTO user_events (user_id, product_id, event_type, event_time)
            VALUES (%s, %s, %s, %s)
        """, (
            data["user_id"],
            data["product_id"],
            data["event_type"],
            data.get("event_time", datetime.utcnow())
        ))

        conn.commit()

        return jsonify({
            "message": "Event created successfully"
        })

    except Exception as e:
        conn.rollback()
        return jsonify({"error": str(e)}), 500

    finally:
        cur.close()
        conn.close()

@app.route("/flash-sales", methods=["GET"])
def get_flash_sales():
    
    conn = get_conn()
    cur = conn.cursor()

    query = """
    SELECT 
        product_id,
        EXTRACT(EPOCH FROM ((window_start + interval '30 minutes') - NOW()))
    FROM flash_sale_alerts
    WHERE NOW() <= window_start + interval '30 minutes';
    """

    cur.execute(query)
    rows = cur.fetchall()

    cur.close()
    conn.close()

    return jsonify([
        {
            "product_id": r[0],
            "seconds_left": max(0, int(r[1]))
        }
        for r in rows
    ])

if __name__ == "__main__":
    app.run(port=5000, debug=True)