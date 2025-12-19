import json
import pika


users = {'1': 'user1', '2': 'user2'}

def get_rabbitmq_connection():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq'))
    return connection

def callback(ch, method, properties, body):
    data = json.loads(body)
    user_id = data['user_id']
    content = data['content']
    correlation_id = data['correlation_id']

    connection = get_rabbitmq_connection()
    channel = connection.channel()

    if user_id in users:
 
        post_id = str(hash(content))  # Простой ID
        message = json.dumps({'user_id': user_id, 'username': users[user_id], 'content': content, 'post_id': post_id})
        channel.basic_publish(exchange='', routing_key='notifications', body=message)

        response = json.dumps({'status': 'created', 'post_id': post_id})
    else:
        # Пользователь не найден
        response = json.dumps({'status': 'rejected'})

    channel.basic_publish(
        exchange='',
        routing_key=properties.reply_to,
        properties=pika.BasicProperties(correlation_id=correlation_id),
        body=response
    )
    connection.close()
    ch.basic_ack(delivery_tag=method.delivery_tag)

if __name__ == '__main__':
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue='user_validation')
    channel.basic_consume(queue='user_validation', on_message_callback=callback)
    print("User Service listening...")
    channel.start_consuming()