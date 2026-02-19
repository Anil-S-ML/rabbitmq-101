import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Declare exchange (idempotent)
exchange_name = 'logs_topic'
channel.exchange_declare(exchange=exchange_name, exchange_type='topic', durable=True)

# Declare queue
queue_name = 'all_logs_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Bind queue to exchange with pattern
# # matches zero or more words (all messages)
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='#')

# Callback function
def callback(ch, method, properties, body):
    print(f"[ALL LOGS CONSUMER] [{method.routing_key}] Received: {body.decode()}")
    # Manual acknowledgement
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

print(f"[*] Waiting for ALL messages on '{queue_name}'...")
print("[*] Pattern: # (matches everything)")
print("[*] To exit press CTRL+C")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping consumer...")
    channel.stop_consuming()

connection.close()

