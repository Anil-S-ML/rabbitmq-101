import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# durable=True makes the queue survive broker restarts
channel.queue_declare(queue='hello', durable=True)

print("Queue 'hello' created.")
connection.close()
