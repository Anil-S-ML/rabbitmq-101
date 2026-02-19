import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Declare exchange (idempotent)
exchange_name = 'logs_topic'
channel.exchange_declare(exchange=exchange_name, exchange_type='topic', durable=True)

# Declare queue
queue_name = 'critical_logs_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Bind queue to exchange with pattern
# *.critical.* matches any message with 'critical' in the middle
# Examples: app.critical.database, system.critical.memory
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='*.critical.*')

# Callback function
def callback(ch, method, properties, body):
    print(f"[CRITICAL CONSUMER] [{method.routing_key}] Received: {body.decode()}")
    # Manual acknowledgement
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

print(f"[*] Waiting for CRITICAL messages on '{queue_name}'...")
print("[*] Pattern: *.critical.*")
print("[*] To exit press CTRL+C")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping consumer...")
    channel.stop_consuming()

connection.close()

