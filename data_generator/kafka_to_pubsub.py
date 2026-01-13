import json
import os
from confluent_kafka import Consumer, KafkaError
from google.cloud import pubsub_v1

# Configuration
KAFKA_TOPIC = 'clickstream_events'
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_GROUP_ID = 'pubsub_bridge_group'

# Set your GCP Project ID and PubSub Topic ID here
PROJECT_ID = os.getenv('GCP_PROJECT_ID', 'your-project-id')
PUBSUB_TOPIC_ID = 'clickstream-events'

# Initialize Kafka Consumer
consumer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': KAFKA_GROUP_ID,
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_conf)
consumer.subscribe([KAFKA_TOPIC])

# Initialize Pub/Sub Publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, PUBSUB_TOPIC_ID)

def run_bridge():
    print(f"Bridge started: Kafka [{KAFKA_TOPIC}] -> Pub/Sub [{PUBSUB_TOPIC_ID}]")
    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(msg.error())
                    break

            # Process message
            data = msg.value().decode('utf-8')
            # print(f"Forwarding event: {data[:50]}...")
            
            # Publish to Pub/Sub
            future = publisher.publish(topic_path, data.encode('utf-8'))
            # future.result() # Block during testing, remove for async throughput

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == '__main__':
    run_bridge()
