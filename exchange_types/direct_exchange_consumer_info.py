import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Declare exchange (idempotent)
exchange_name = 'direct_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='direct', durable=True)

# Declare queue
queue_name = 'info_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Bind queue to exchange with multiple routing keys
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='info')
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='warning')

# Callback function
def callback(ch, method, properties, body):
    print(f"[INFO CONSUMER] [{method.routing_key}] Received: {body.decode()}")
    # Manual acknowledgement
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

print(f"[*] Waiting for INFO and WARNING messages on '{queue_name}'...")
print("[*] To exit press CTRL+C")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping consumer...")
    channel.stop_consuming()

connection.close()

