import pika
import threading
import time
from datetime import datetime


class RabbitMQSimulation:
    def __init__(self):
        self.running = True

    def get_connection(self):
        """Create a new connection for each thread"""
        return pika.BlockingConnection(pika.ConnectionParameters('localhost'))

    def log(self, message, color_code='0'):
        """Print colored log messages with timestamp"""
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"\033[9{color_code}m[{timestamp}] {message}\033[0m")

    # ==================== DIRECT EXCHANGE ====================
    def setup_direct_exchange(self):
        """Setup Direct Exchange with queues and bindings"""
        connection = self.get_connection()
        channel = connection.channel()

        channel.exchange_declare(
            exchange='direct_logs', exchange_type='direct', durable=True)
        channel.queue_declare(queue='error_queue', durable=True)
        channel.queue_declare(queue='info_queue', durable=True)

        channel.queue_bind(exchange='direct_logs',
                           queue='error_queue', routing_key='error')
        channel.queue_bind(exchange='direct_logs',
                           queue='info_queue', routing_key='info')
        channel.queue_bind(exchange='direct_logs',
                           queue='info_queue', routing_key='warning')

        connection.close()
        self.log("✓ Direct Exchange setup complete", '2')

    def direct_producer(self):
        """Producer for Direct Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        messages = [
            ('error', 'Database connection failed'),
            ('info', 'User logged in'),
            ('warning', 'High memory usage'),
            ('error', 'API timeout'),
            ('info', 'Cache cleared')
        ]

        time.sleep(2)
        for routing_key, message in messages:
            if not self.running:
                break
            channel.basic_publish(
                exchange='direct_logs',
                routing_key=routing_key,
                body=message,
                properties=pika.BasicProperties(delivery_mode=2)
            )
            self.log(f"[DIRECT] Sent [{routing_key}]: {message}", '3')
            time.sleep(1)

        connection.close()

    def direct_consumer(self, queue_name, consumer_name):
        """Consumer for Direct Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        def callback(ch, method, properties, body):
            self.log(
                f"[DIRECT-{consumer_name}] Received [{method.routing_key}]: {body.decode()}", '4')
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(
            queue=queue_name, on_message_callback=callback, auto_ack=False)
        self.log(f"[DIRECT-{consumer_name}] Listening on {queue_name}...", '6')

        while self.running:
            connection.process_data_events(time_limit=1)

        connection.close()

    # ==================== FANOUT EXCHANGE ====================
    def setup_fanout_exchange(self):
        """Setup Fanout Exchange with queues and bindings"""
        connection = self.get_connection()
        channel = connection.channel()

        channel.exchange_declare(
            exchange='logs_fanout', exchange_type='fanout', durable=True)
        channel.queue_declare(queue='fanout_queue_1', durable=True)
        channel.queue_declare(queue='fanout_queue_2', durable=True)

        channel.queue_bind(exchange='logs_fanout', queue='fanout_queue_1')
        channel.queue_bind(exchange='logs_fanout', queue='fanout_queue_2')

        connection.close()
        self.log("✓ Fanout Exchange setup complete", '2')

    def fanout_producer(self):
        """Producer for Fanout Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        messages = [
            'System broadcast: Maintenance in 1 hour',
            'Alert: New version deployed',
            'Notification: Backup completed'
        ]

        time.sleep(3)
        for message in messages:
            if not self.running:
                break
            channel.basic_publish(
                exchange='logs_fanout',
                routing_key='',
                body=message,
                properties=pika.BasicProperties(delivery_mode=2)
            )
            self.log(f"[FANOUT] Broadcast: {message}", '5')
            time.sleep(1.5)

        connection.close()

    def fanout_consumer(self, queue_name, consumer_id):
        """Consumer for Fanout Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        def callback(ch, method, properties, body):
            self.log(
                f"[FANOUT-Consumer{consumer_id}] Received: {body.decode()}", '1')
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(
            queue=queue_name, on_message_callback=callback, auto_ack=False)
        self.log(
            f"[FANOUT-Consumer{consumer_id}] Listening on {queue_name}...", '6')

        while self.running:
            connection.process_data_events(time_limit=1)

        connection.close()

    # ==================== TOPIC EXCHANGE ====================
    def setup_topic_exchange(self):
        """Setup Topic Exchange with queues and bindings"""
        connection = self.get_connection()
        channel = connection.channel()

        channel.exchange_declare(
            exchange='logs_topic', exchange_type='topic', durable=True)
        channel.queue_declare(queue='critical_queue', durable=True)
        channel.queue_declare(queue='all_logs_queue', durable=True)

        channel.queue_bind(exchange='logs_topic',
                           queue='critical_queue', routing_key='*.critical.*')
        channel.queue_bind(exchange='logs_topic',
                           queue='all_logs_queue', routing_key='#')

        connection.close()
        self.log("✓ Topic Exchange setup complete", '2')

    def topic_producer(self):
        """Producer for Topic Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        messages = [
            ('app.critical.database', 'Critical: DB connection lost'),
            ('app.info.startup', 'Info: App started'),
            ('system.critical.memory', 'Critical: Memory at 95%'),
            ('network.warning.latency', 'Warning: High latency detected')
        ]

        time.sleep(4)
        for routing_key, message in messages:
            if not self.running:
                break
            channel.basic_publish(
                exchange='logs_topic',
                routing_key=routing_key,
                body=message,
                properties=pika.BasicProperties(delivery_mode=2)
            )
            self.log(f"[TOPIC] Sent [{routing_key}]: {message}", '7')
            time.sleep(1.5)

        connection.close()

    def topic_consumer(self, queue_name, consumer_name, pattern):
        """Consumer for Topic Exchange"""
        connection = self.get_connection()
        channel = connection.channel()

        def callback(ch, method, properties, body):
            self.log(
                f"[TOPIC-{consumer_name}] [{method.routing_key}]: {body.decode()}", '2')
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(
            queue=queue_name, on_message_callback=callback, auto_ack=False)
        self.log(
            f"[TOPIC-{consumer_name}] Listening on {queue_name} (pattern: {pattern})...", '6')

        while self.running:
            connection.process_data_events(time_limit=1)

        connection.close()

    # ==================== MAIN SIMULATION ====================
    def run(self):
        """Run the complete simulation"""
        print("\n" + "="*70)
        print("🐰 RabbitMQ Exchange Types Simulation")
        print("="*70 + "\n")

        # Setup all exchanges
        self.log("Setting up exchanges...", '6')
        self.setup_direct_exchange()
        self.setup_fanout_exchange()
        self.setup_topic_exchange()
        print()

        # Create all threads
        threads = []

        # Direct Exchange threads
        threads.append(threading.Thread(
            target=self.direct_consumer, args=('error_queue', 'ERROR')))
        threads.append(threading.Thread(
            target=self.direct_consumer, args=('info_queue', 'INFO')))
        threads.append(threading.Thread(target=self.direct_producer))

        # Fanout Exchange threads
        threads.append(threading.Thread(
            target=self.fanout_consumer, args=('fanout_queue_1', '1')))
        threads.append(threading.Thread(
            target=self.fanout_consumer, args=('fanout_queue_2', '2')))
        threads.append(threading.Thread(target=self.fanout_producer))

        # Topic Exchange threads
        threads.append(threading.Thread(target=self.topic_consumer, args=(
            'critical_queue', 'CRITICAL', '*.critical.*')))
        threads.append(threading.Thread(
            target=self.topic_consumer, args=('all_logs_queue', 'ALL', '#')))
        threads.append(threading.Thread(target=self.topic_producer))

        # Start all threads
        for thread in threads:
            thread.daemon = True
            thread.start()

        try:
            # Let simulation run for 15 seconds
            time.sleep(15)
        except KeyboardInterrupt:
            pass
        finally:
            self.log("\n🛑 Stopping simulation...", '1')
            self.running = False

            # Wait for all threads to finish
            for thread in threads:
                thread.join(timeout=2)

            print("\n" + "="*70)
            print("✓ Simulation completed!")
            print("="*70 + "\n")


if __name__ == "__main__":
    simulation = RabbitMQSimulation()
    simulation.run()
