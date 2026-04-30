import csv
import json
import os
import time
import glob
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
TOPIC = os.getenv('KAFKA_TOPIC', 'sales_data')
DATA_DIR = '/app/source_data'

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

csv_files = sorted(glob.glob(os.path.join(DATA_DIR, 'MOCK_DATA*.csv')))
print(f"Found {len(csv_files)} files: {csv_files}")

for file_path in csv_files:
    with open(file_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            producer.send(TOPIC, value=row)
            print(f"Sent: id={row.get('id', '?')}")
            time.sleep(0.05)

producer.flush()
producer.close()
print("All data sent.")