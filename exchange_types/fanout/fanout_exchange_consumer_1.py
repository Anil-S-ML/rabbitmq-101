import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Declare exchange (idempotent)
exchange_name = 'logs_fanout'
channel.exchange_declare(exchange=exchange_name, exchange_type='fanout', durable=True)

# Declare queue
queue_name = 'logs_queue_1'
channel.queue_declare(queue=queue_name, durable=True)

# Bind queue to exchange (no routing key needed for fanout)
channel.queue_bind(exchange=exchange_name, queue=queue_name)

# Callback function
def callback(ch, method, properties, body):
    print(f"[CONSUMER 1] Received: {body.decode()}")
    # Manual acknowledgement
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

print(f"[*] Consumer 1 waiting for messages on '{queue_name}'...")
print("[*] To exit press CTRL+C")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping consumer...")
    channel.stop_consuming()

connection.close()

