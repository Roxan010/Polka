import json
import uuid
from flask import Flask, request, jsonify
import pika

app = Flask(__name__)

# Подключение к RabbitMQ
def get_rabbitmq_connection():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq'))
    return connection

@app.route('/posts', methods=['POST'])
def create_post():
    data = request.json
    user_id = data.get('user_id')
    post_content = data.get('content')

    if not user_id or not post_content:
        return jsonify({'error': 'user_id and content required'}), 400


    correlation_id = str(uuid.uuid4())


    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue='user_validation')
    channel.queue_declare(queue='post_created')
    channel.queue_declare(queue='post_rejected')

    result = channel.queue_declare(queue='', exclusive=True)
    callback_queue = result.method.queue

    message = json.dumps({'user_id': user_id, 'content': post_content, 'correlation_id': correlation_id})
    channel.basic_publish(
        exchange='',
        routing_key='user_validation',
        properties=pika.BasicProperties(reply_to=callback_queue, correlation_id=correlation_id),
        body=message
    )

    response = None
    def on_response(ch, method, props, body):
        nonlocal response
        if props.correlation_id == correlation_id:
            response = json.loads(body)
            ch.stop_consuming()

    channel.basic_consume(queue=callback_queue, on_message_callback=on_response, auto_ack=True)
    channel.start_consuming()

    connection.close()

    if response and response.get('status') == 'created':
        return jsonify({'message': 'Post created', 'post_id': response.get('post_id')}), 201
    else:
        return jsonify({'error': 'User not found or invalid'}), 400

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5001)