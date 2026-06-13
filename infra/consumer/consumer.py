# Import necessary libraries
import json
import boto3
import time
from kafka import KafkaConsumer 

# Connection to MinIO
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

bucket_name = "bronze-transactions"

# Initialize Kafka consumer
consumer = KafkaConsumer(
    # Subscribe to the 'stock-quotes' topic
    'stock-quotes',
    # Kafka configuration
    bootstrap_servers=['localhost:29092'],
    # Deserialize the JSON messages
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    # Enable auto commit of offsets and set a consumer group ID
    enable_auto_commit=True,
    # Start consuming from the earliest offset if no previous offset is found
    auto_offset_reset='earliest',
    # Set the consumer group ID for managing offsets and load balancing
    group_id='bronze-consumer'
)

print("Consumer streaming and saving to MinIO...")

# Main loop to consume messages from Kafka and store in MinIO
for message in consumer:
    record = message.value
    symbol = record.get('symbol')
    ts = record.get('fetched_at', int(time.time()))
    key = f"{symbol}/{ts}.json"

    # Save the record to MinIO with a structured key based on symbol and timestamp
    s3.put_object(
        Bucket=bucket_name,
        Key=key,
        Body=json.dumps(record),
        ContentType='application/json'
    )
    print(f"Saved record for {symbol} = s3://{bucket_name}/{key}")