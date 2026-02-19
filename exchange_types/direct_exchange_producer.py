import pika
import sys

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# 1. Create Direct Exchange
exchange_name = 'direct_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='direct', durable=True)

# 2. Create Two Queues
queue1 = 'error_queue'
queue2 = 'info_queue'

channel.queue_declare(queue=queue1, durable=True)
channel.queue_declare(queue=queue2, durable=True)

# 3. Bind Queues to Exchange with routing keys
# error_queue will receive messages with routing key 'error'
channel.queue_bind(exchange=exchange_name, queue=queue1, routing_key='error')

# info_queue will receive messages with routing keys 'info' and 'warning'
channel.queue_bind(exchange=exchange_name, queue=queue2, routing_key='info')
channel.queue_bind(exchange=exchange_name, queue=queue2, routing_key='warning')

# 4. Send Messages with different routing keys
messages = [
    ('error', 'This is an ERROR message'),
    ('info', 'This is an INFO message'),
    ('warning', 'This is a WARNING message'),
    ('error', 'Another ERROR occurred'),
    ('info', 'System running normally')
]

print(f"Sending messages to '{exchange_name}' exchange...")
print("-" * 50)

for routing_key, message in messages:
    channel.basic_publish(
        exchange=exchange_name,
        routing_key=routing_key,
        body=message,
        properties=pika.BasicProperties(
            delivery_mode=2  # make message persistent
        )
    )
    print(f"Sent [{routing_key}]: {message}")

print("-" * 50)
print("All messages sent!")
print(f"\nQueue bindings:")
print(f"  - '{queue1}' receives: error")
print(f"  - '{queue2}' receives: info, warning")

connection.close()

