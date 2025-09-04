import os
import json
import time
import random
import logging
import threading
from datetime import datetime, timedelta
import multiprocessing as mp
from kafka import KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import start_http_server, Counter, Gauge, Histogram
import click

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Prometheus metrics
MESSAGES_SENT = Counter('kafka_messages_sent_total', 'Total messages sent to Kafka', ['topic', 'partition'])
MESSAGES_FAILED = Counter('kafka_messages_failed_total', 'Total failed messages', ['topic'])
PRODUCER_LATENCY = Histogram('kafka_producer_latency_seconds', 'Message send latency', ['topic'])
THROUGHPUT = Gauge('kafka_producer_throughput_messages_per_second', 'Messages per second', ['topic'])

class TransactionEvent:
    def __init__(self):
        self.transaction_id = f"txn_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"
        self.user_id = f"user_{random.randint(10000, 99999)}"
        self.amount = round(random.uniform(10.0, 1000.0), 2)
        self.currency = "USD"
        self.merchant_id = random.choice(["amazon", "walmart", "target", "starbucks", "mcdonalds", "uber", "lyft", "netflix"])
        self.category = random.choice(["food", "transport", "entertainment", "shopping", "utilities", "healthcare"])
        self.location = {
            "latitude": random.uniform(37.0, 38.0),
            "longitude": random.uniform(-122.5, -121.5)
        }
        self.timestamp = datetime.utcnow().isoformat() + "Z"
        self.device_type = random.choice(["mobile", "desktop", "tablet"])
        self.payment_method = random.choice(["credit_card", "debit_card", "digital_wallet"])
        self.fraud_score = round(random.uniform(0.0, 1.0), 3)

    def to_json(self):
        return json.dumps(self.__dict__)

class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str, topic: str, process_id: int):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.process_id = process_id
        self.producer = None
        self.running = False
        self.messages_sent = 0
        self.messages_failed = 0
        self.start_time = None

    def connect(self) -> bool:
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: v.encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8'),
                acks='all',
                retries=3,
                batch_size=16384,
                linger_ms=10,
                compression_type='snappy'
            )
            logger.info(f"Producer {self.process_id} connected to Kafka")
            return True
        except Exception as e:
            logger.error(f"Producer {self.process_id} failed to connect: {e}")
            return False

    def send_message(self, event: TransactionEvent) -> bool:
        if not self.producer:
            return False

        try:
            start_time = time.time()
            future = self.producer.send(
                self.topic,
                key=event.user_id,
                value=event.to_json()
            )
            record_metadata = future.get(timeout=10)
            
            latency = time.time() - start_time
            self.messages_sent += 1
            
            # Update metrics
            MESSAGES_SENT.labels(topic=self.topic, partition=record_metadata.partition).inc()
            PRODUCER_LATENCY.labels(topic=self.topic).observe(latency)
            
            if self.messages_sent % 1000 == 0:
                logger.info(f"Producer {self.process_id}: Sent {self.messages_sent} messages")
            
            return True
            
        except KafkaError as e:
            self.messages_failed += 1
            MESSAGES_FAILED.labels(topic=self.topic).inc()
            logger.error(f"Producer {self.process_id} send error: {e}")
            return False

    def produce_events(self, events_per_minute: int, duration_minutes: int = None):
        if not self.connect():
            return

        self.running = True
        self.start_time = time.time()
        
        # Calculate delay between messages
        messages_per_second = events_per_minute / 60.0
        delay_between_messages = 1.0 / messages_per_second
        
        end_time = None
        if duration_minutes:
            end_time = time.time() + (duration_minutes * 60)

        logger.info(f"Producer {self.process_id} starting: {events_per_minute} events/min")

        while self.running:
            if end_time and time.time() >= end_time:
                break

            event = TransactionEvent()
            self.send_message(event)
            
            # Update throughput metric
            elapsed = time.time() - self.start_time
            if elapsed > 0:
                current_throughput = self.messages_sent / elapsed
                THROUGHPUT.labels(topic=self.topic).set(current_throughput)
            
            time.sleep(delay_between_messages)

        self.producer.close()
        logger.info(f"Producer {self.process_id} finished: {self.messages_sent} sent, {self.messages_failed} failed")

def producer_worker(process_id: int, bootstrap_servers: str, topic: str, events_per_minute: int, duration_minutes: int = None):
    producer = KafkaEventProducer(bootstrap_servers, topic, process_id)
    producer.produce_events(events_per_minute, duration_minutes)

@click.command()
@click.option('--bootstrap-servers', default='localhost:9092', help='Kafka bootstrap servers')
@click.option('--topic', default='transactions', help='Kafka topic')
@click.option('--events-per-minute', default=25000, help='Events per minute per process')
@click.option('--processes', default=4, help='Number of producer processes')
@click.option('--duration-minutes', default=None, type=int, help='Duration to run in minutes')
@click.option('--metrics-port', default=8000, help='Prometheus metrics port')
@click.option('--log-level', default='INFO', help='Logging level')
def main(bootstrap_servers, topic, events_per_minute, processes, duration_minutes, metrics_port, log_level):
    """Kafka Producer for Streaming Analytics Platform"""
    
    # Set log level
    logging.getLogger().setLevel(getattr(logging, log_level.upper()))
    
    # Start Prometheus metrics server
    start_http_server(metrics_port)
    logger.info(f"Metrics server started on port {metrics_port}")
    
    # Calculate events per process
    events_per_process = events_per_minute // processes
    
    # Start producer processes
    processes_list = []
    for i in range(processes):
        p = mp.Process(
            target=producer_worker,
            args=(i, bootstrap_servers, topic, events_per_process, duration_minutes)
        )
        p.start()
        processes_list.append(p)
    
    try:
        # Wait for all processes to complete
        for p in processes_list:
            p.join()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal, stopping producers...")
        for p in processes_list:
            p.terminate()
            p.join()

if __name__ == '__main__':
    main()
