"""
Question 3: Consumer - Count trips with trip_distance > 5.0
Reads all messages from 'green-trips' topic and counts qualifying trips.
"""
import json

from kafka import KafkaConsumer

server = 'localhost:9092'
topic_name = 'green-trips'

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset='earliest',
    group_id='green-trips-counter',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=10000  # Stop after 10 seconds of no messages
)

print(f"Listening to {topic_name}...")

count = 0
total = 0

for message in consumer:
    trip = message.value
    total += 1
    if trip.get('trip_distance', 0) > 5.0:
        count += 1
    if total % 10000 == 0:
        print(f"Processed {total} messages, {count} trips with distance > 5.0 so far...")

print(f"\nTotal messages: {total}")
print(f"Trips with trip_distance > 5.0: {count}")

consumer.close()
