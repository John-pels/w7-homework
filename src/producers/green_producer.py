"""
Question 2: Producer - Send green taxi trip data to Redpanda
Reads parquet file, filters columns, converts datetime to string, and sends to 'green-trips' topic.
"""
import json
from time import time

import pandas as pd
from kafka import KafkaProducer

# Download Green Taxi Trip data for October 2025
url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"
columns = [
    'lpep_pickup_datetime',
    'lpep_dropoff_datetime',
    'PULocationID',
    'DOLocationID',
    'passenger_count',
    'trip_distance',
    'tip_amount',
    'total_amount',
]

print("Reading parquet file...")
df = pd.read_parquet(url, columns=columns)
print(f"Read {len(df)} rows")

# Setup Kafka producer
server = 'localhost:9092'
producer = KafkaProducer(
    bootstrap_servers=[server],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'green-trips'

t0 = time()

for _, row in df.iterrows():
    # Convert row to dict and handle datetime columns
    row_dict = row.to_dict()
    # Convert Timestamp objects to strings
    row_dict['lpep_pickup_datetime'] = str(row_dict['lpep_pickup_datetime'])
    row_dict['lpep_dropoff_datetime'] = str(row_dict['lpep_dropoff_datetime'])
    producer.send(topic_name, value=row_dict)

producer.flush()

t1 = time()
print(f'took {(t1 - t0):.2f} seconds')
