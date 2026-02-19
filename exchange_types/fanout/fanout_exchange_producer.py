import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# 1. Create Fanout Exchange
exchange_name = 'logs_fanout'
channel.exchange_declare(exchange=exchange_name, exchange_type='fanout', durable=True)

# 2. Create Two Queues
queue1 = 'logs_queue_1'
queue2 = 'logs_queue_2'

channel.queue_declare(queue=queue1, durable=True)
channel.queue_declare(queue=queue2, durable=True)

# 3. Bind Queues to Exchange
# In fanout, routing_key is ignored - all queues get all messages
channel.queue_bind(exchange=exchange_name, queue=queue1)
channel.queue_bind(exchange=exchange_name, queue=queue2)

# 4. Send Messages
messages = [
    'First broadcast message',
    'Second broadcast message',
    'Third broadcast message',
    'System notification: All services running',
    'Alert: Maintenance scheduled'
]

print(f"Sending messages to '{exchange_name}' fanout exchange...")
print("Note: ALL bound queues will receive ALL messages")
print("-" * 50)

for message in messages:
    channel.basic_publish(
        exchange=exchange_name,
        routing_key='',  # routing_key is ignored in fanout
        body=message,
        properties=pika.BasicProperties(
            delivery_mode=2  # make message persistent
        )
    )
    print(f"Broadcasted: {message}")

print("-" * 50)
print("All messages sent!")
print(f"\nQueue bindings:")
print(f"  - '{queue1}' receives: ALL messages")
print(f"  - '{queue2}' receives: ALL messages")

connection.close()

