import json
import time
import random
import uuid
import datetime
from faker import Faker
from confluent_kafka import Producer
import socket

# Initialize Faker
fake = Faker()

# Kafka Configuration
conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': socket.gethostname(),
    'acks': 'all'
}

producer = Producer(conf)

TOPIC_NAME = 'clickstream_events'

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        # print(f'Message delivered to {msg.topic()} [{msg.partition()}]')
        pass

def generate_event():
    current_time = datetime.datetime.now().isoformat()
    
    event_type = random.choices(
        ['view_product', 'add_to_cart', 'purchase', 'login', 'search'],
        weights=[0.6, 0.2, 0.05, 0.05, 0.1],
        k=1
    )[0]
    
    user_id = str(random.randint(1, 1000)) if random.random() > 0.1 else None # 10% anonymous traffic
    
    event = {
        'event_id': str(uuid.uuid4()),
        'event_timestamp': current_time,
        'event_type': event_type,
        'user_id': user_id,
        'product_id': str(random.randint(100, 500)),
        'session_id': str(uuid.uuid4()),
        'device_info': fake.user_agent(),
        'ip_address': fake.ipv4(),
        'geo_location': f"{fake.latitude()},{fake.longitude()}",
        'event_date': current_time[:10]  # Useful for partitioning
    }
    return event

def produce_events(batch_size=10000, delay=0.0001):
    print(f"Starting producer on topic: {TOPIC_NAME}...")
    try:
        while True:
            event = generate_event()
            
            producer.produce(
                TOPIC_NAME,
                key=event['user_id'] if event['user_id'] else 'anonymous',
                value=json.dumps(event),
                callback=delivery_report
            )
            
            # Serve delivery reports from previous produce() calls.
            producer.poll(0)
            
            # Simulate high throughput
            # time.sleep(delay) 

    except KeyboardInterrupt:
        print("Interrupted.")
    finally:
        print("Flushing records...")
        producer.flush()

if __name__ == '__main__':
    # Create topic via admin api if needed usually, but here relies on auto-create
    produce_events()
