import json
import pika

def get_rabbitmq_connection():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq'))
    return connection

def callback(ch, method, properties, body):
    data = json.loads(body)
    username = data['username']
    message = f"Новый пост пользователя {username} опубликован!"
    print(f"Notification: {message}") 
    ch.basic_ack(delivery_tag=method.delivery_tag)

if __name__ == '__main__':
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue='notifications')
    channel.basic_consume(queue='notifications', on_message_callback=callback)
    print("Notification Service listening...")
    channel.start_consuming()