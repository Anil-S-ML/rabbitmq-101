import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Queue should already exist
channel.queue_declare(queue='hello', durable=True)

# Send persistent message
channel.basic_publish(
    exchange='',
    routing_key='hello',
    body='Hello Anil! 456',
    properties=pika.BasicProperties(
        delivery_mode=2  # make message persistent
    )
)

print("Message sent!")
connection.close()
