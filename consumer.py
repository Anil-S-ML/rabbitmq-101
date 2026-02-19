import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

channel.queue_declare(queue='hello', durable=True)

# Callback function
def callback(ch, method, properties, body):
    print("Received:", body)
    # Manual acknowledgement
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming
channel.basic_consume(queue='hello', on_message_callback=callback, auto_ack=False)

print("Waiting for messages...")
channel.start_consuming()
