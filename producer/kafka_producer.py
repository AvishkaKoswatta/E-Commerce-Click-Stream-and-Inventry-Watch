import random
import time
from datetime import datetime, timedelta
import psycopg2
from dotenv import load_dotenv
import os

load_dotenv()


DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": int(os.getenv("DB_PORT")),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}

EVENT_TYPES = ["view", "add_to_cart", "purchase"]
EVENT_WEIGHTS = [0.8, 0.15, 0.05]

EVENTS_PER_BATCH = 20

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def generate_event():
    now = datetime.utcnow()

    event_time = now + timedelta(seconds=random.randint(-5, 5))

    return (
        random.randint(1, 1000),                    # user_id
        f"product_{random.randint(1, 100)}",        # product_id
        random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0],
        event_time
    )

def main():
    print("PostgreSQL Event Producer Started")
    print("Streaming events with realistic timing...")
    print("-" * 50)

    conn = get_connection()
    cursor = conn.cursor()

    try:
        while True:
            events = [generate_event() for _ in range(EVENTS_PER_BATCH)]

            cursor.executemany(
                """
                INSERT INTO user_events (user_id, product_id, event_type, event_time)
                VALUES (%s, %s, %s, %s)
                """,
                events
            )

            conn.commit()

            sample = random.choice(events)
            print(
                f"[{sample[3]}] User {sample[0]} | "
                f"{sample[1]} | {sample[2]}"
            )

            
            time.sleep(random.uniform(0.1, 0.5))

    except KeyboardInterrupt:
        print("\nStopped by user.")

    finally:
        cursor.close()
        conn.close()
        print("Connection closed.")


if __name__ == "__main__":
    main()