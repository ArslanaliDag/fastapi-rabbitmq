import os
import pika
import json
import uuid
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

def send_test_notification():
    credentials = pika.PlainCredentials(
        os.getenv('RABBITMQ_USER'),
        os.getenv('RABBITMQ_PASSWORD')
    )
    
    connection_params = pika.ConnectionParameters(
        host=os.getenv('RABBITMQ_HOST', 'localhost'),
        port=int(os.getenv('RABBITMQ_PORT', 5672)),
        credentials=credentials
    )
    
    try:
        with pika.BlockingConnection(connection_params) as conn:
            with conn.channel() as ch:
                ch.queue_declare(queue="notifications", durable=True)
                
                test_message = {
                    "message_id": str(uuid.uuid4()),
                    "email": "test@example.com",
                    "subject": "Test Notification",
                    "message": "This is a test message",
                    "priority": "high",
                    "created_at": datetime.now().isoformat()
                }
                
                ch.basic_publish(
                    exchange="",
                    routing_key="notifications",
                    body=json.dumps(test_message),
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                
                print(f"✅ Тестовое сообщение отправлено: {test_message['message_id']}")
                
    except Exception as e:
        print(f"❌ Ошибка: {e}")

if __name__ == "__main__":
    send_test_notification()