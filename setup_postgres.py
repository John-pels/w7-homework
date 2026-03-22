"""
Setup PostgreSQL tables for Flink job results (Questions 4, 5, 6)
"""
import psycopg2

conn = psycopg2.connect(
    host='localhost',
    port=5432,
    database='postgres',
    user='postgres',
    password='postgres'
)
conn.autocommit = True
cur = conn.cursor()

# Q4: Tumbling window - pickup location trips
cur.execute("""
    DROP TABLE IF EXISTS tumbling_pickup_trips;
    CREATE TABLE tumbling_pickup_trips (
        window_start TIMESTAMP,
        PULocationID INT,
        num_trips BIGINT,
        PRIMARY KEY (window_start, PULocationID)
    );
""")
print("Created table: tumbling_pickup_trips")

# Q5: Session window - trip sessions
cur.execute("""
    DROP TABLE IF EXISTS session_window_trips;
    CREATE TABLE session_window_trips (
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        PULocationID INT,
        num_trips BIGINT,
        PRIMARY KEY (window_start, window_end, PULocationID)
    );
""")
print("Created table: session_window_trips")

# Q6: Tumbling window - tip amounts
cur.execute("""
    DROP TABLE IF EXISTS tumbling_tip_amount;
    CREATE TABLE tumbling_tip_amount (
        window_start TIMESTAMP,
        total_tips DOUBLE PRECISION,
        PRIMARY KEY (window_start)
    );
""")
print("Created table: tumbling_tip_amount")

cur.close()
conn.close()
print("\nAll tables created successfully!")
