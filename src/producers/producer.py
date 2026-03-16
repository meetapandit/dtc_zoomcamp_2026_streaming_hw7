import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

import pandas as pd
import json
import time
from kafka import KafkaProducer
from src.models import ride_from_row, ride_serializer, Ride

url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"
columns = ['lpep_pickup_datetime', 'lpep_dropoff_datetime', 'PULocationID', 'DOLocationID', 'trip_distance', 'tip_amount', 'total_amount']
df = pd.read_parquet(url, columns=columns)

print(df.head())

# Ride(PULocationID=186, DOLocationID=79, trip_distance=1.72,
#      total_amount=17.31, lpep_pickup_datetime=1730429702000)

producer = KafkaProducer(
                bootstrap_servers=['localhost:9092']
                , value_serializer=ride_serializer
            )

topic_name = 'green-trips'

t0 = time.time()

for _, row in df.iterrows():
    ride = ride_from_row(row)
    producer.send(topic_name, value=ride)
    print(f"Sent: {ride}")

producer.flush()

t1 = time.time()
print(f'took {(t1 - t0):.2f} seconds')

# producer.send(topic_name, value=ride)
# producer.flush()