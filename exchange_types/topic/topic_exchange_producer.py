import pika

# Establish connection
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# 1. Create Topic Exchange
exchange_name = 'logs_topic'
channel.exchange_declare(exchange=exchange_name, exchange_type='topic', durable=True)

# 2. Create Two Queues
queue1 = 'critical_logs_queue'
queue2 = 'all_logs_queue'

channel.queue_declare(queue=queue1, durable=True)
channel.queue_declare(queue=queue2, durable=True)

# 3. Bind Queues to Exchange with pattern-based routing keys
# critical_logs_queue receives only *.critical.* messages
channel.queue_bind(exchange=exchange_name, queue=queue1, routing_key='*.critical.*')

# all_logs_queue receives all messages from any facility
channel.queue_bind(exchange=exchange_name, queue=queue2, routing_key='#')

# 4. Send Messages with different routing key patterns
messages = [
    ('app.critical.database', 'Critical: Database connection failed'),
    ('app.error.api', 'Error: API timeout'),
    ('system.critical.memory', 'Critical: Memory usage at 95%'),
    ('app.info.startup', 'Info: Application started successfully'),
    ('system.warning.disk', 'Warning: Disk space low'),
    ('network.critical.firewall', 'Critical: Firewall breach detected')
]

print(f"Sending messages to '{exchange_name}' topic exchange...")
print("Routing key pattern: <facility>.<severity>.<component>")
print("-" * 60)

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

print("-" * 60)
print("All messages sent!")
print(f"\nQueue bindings:")
print(f"  - '{queue1}' pattern: *.critical.* (only critical messages)")
print(f"  - '{queue2}' pattern: # (all messages)")

connection.close()

