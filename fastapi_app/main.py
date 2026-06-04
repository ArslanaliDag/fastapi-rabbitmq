from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, EmailStr
from datetime import datetime
import uuid
import os
import pika
import json
from typing import Optional

app = FastAPI(title="Notification Service API")

# Модели данных
class NotificationRequest(BaseModel):
    email: EmailStr
    subject: str
    message: str
    priority: Optional[str] = "normal"
    
class NotificationResponse(BaseModel):
    message_id: str
    status: str
    queued_at: str

# Подключение к RabbitMQ
def get_rabbitmq_connection():
    credentials = pika.PlainCredentials(
        os.getenv('RABBITMQ_USER', 'admin'),
        os.getenv('RABBITMQ_PASSWORD', 'admin123')
    )
    
    connection_params = pika.ConnectionParameters(
        host=os.getenv('RABBITMQ_HOST', 'rabbitmq'),
        port=int(os.getenv('RABBITMQ_PORT', 5672)),
        credentials=credentials,
        heartbeat=600
    )
    
    return pika.BlockingConnection(connection_params)

def publish_notification(notification_data: dict):
    """Отправка уведомления в RabbitMQ"""
    connection = None
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # Объявляем durable очередь
        channel.queue_declare(queue="notifications", durable=True)
        
        # Отправляем сообщение
        channel.basic_publish(
            exchange="",
            routing_key="notifications",
            body=json.dumps(notification_data),
            properties=pika.BasicProperties(
                delivery_mode=2,  # persistent
                content_type="application/json"
            )
        )
        
        print(f"✅ Сообщение отправлено: {notification_data['message_id']}")
        
    except Exception as e:
        print(f"❌ Ошибка отправки: {e}")
        raise
    finally:
        if connection and not connection.is_closed:
            connection.close()

@app.post("/send-notification", response_model=NotificationResponse)
async def send_notification(notification: NotificationRequest, background_tasks: BackgroundTasks):
    """Отправка уведомления через RabbitMQ"""
    
    # Генерируем ID сообщения
    message_id = str(uuid.uuid4())
    
    # Подготавливаем данные
    notification_data = {
        "message_id": message_id,
        "email": notification.email,
        "subject": notification.subject,
        "message": notification.message,
        "priority": notification.priority,
        "created_at": datetime.now().isoformat()
    }
    
    # Отправляем в RabbitMQ (в фоне, чтобы не блокировать ответ)
    try:
        publish_notification(notification_data)
        return NotificationResponse(
            message_id=message_id,
            status="queued",
            queued_at=datetime.now().isoformat()
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to queue message: {str(e)}")

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "fastapi-producer"}

@app.get("/queue-status")
async def queue_status():
    """Проверка статуса очереди"""
    connection = None
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        result = channel.queue_declare(queue="notifications", passive=True)
        
        return {
            "queue": "notifications",
            "message_count": result.method.message_count,
            "consumer_count": result.method.consumer_count
        }
    except Exception as e:
        return {"error": str(e)}
    finally:
        if connection and not connection.is_closed:
            connection.close()