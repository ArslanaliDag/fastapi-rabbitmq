import os
import json
import time
import signal
import sys
from dotenv import load_dotenv
import pika
from pika.exceptions import AMQPConnectionError
import logging

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

load_dotenv()

# Получаем ID воркера из переменной окружения (для отладки)
WORKER_ID = os.getenv('WORKER_ID', 'unknown')

class NotificationWorker:
    def __init__(self):
        self.connection = None
        self.channel = None
        self.running = True
        
    def connect(self):
        """Подключение к RabbitMQ"""
        credentials = pika.PlainCredentials(
            os.getenv('RABBITMQ_USER', 'admin'),
            os.getenv('RABBITMQ_PASSWORD', 'admin123')
        )
        
        connection_params = pika.ConnectionParameters(
            host=os.getenv('RABBITMQ_HOST', 'rabbitmq'),
            port=int(os.getenv('RABBITMQ_PORT', 5672)),
            credentials=credentials,
            heartbeat=600,
            blocked_connection_timeout=300
        )
        
        self.connection = pika.BlockingConnection(connection_params)
        self.channel = self.connection.channel()
        
        # Объявляем durable очередь
        self.channel.queue_declare(queue="notifications", durable=True)
        
        # Важно для нескольких consumer'ов!
        self.channel.basic_qos(prefetch_count=1)
        
        logger.info(f"Worker {WORKER_ID} подключен к RabbitMQ")
    
    def process_notification(self, ch, method, properties, body):
        """Обработка уведомления"""
        try:
            notification = json.loads(body)
            logger.info(f"[{WORKER_ID}] Обработка уведомления {notification['message_id']}")
            logger.info(f"  Email: {notification['email']}")
            logger.info(f"  Subject: {notification['subject']}")
            
            # Имитация отправки email
            # В реальном приложении здесь был бы код отправки
            time.sleep(2)  # Симулируем работу
            
            # Имитация успеха/ошибки
            success = self.send_email(notification)
            
            if success:
                logger.info(f"[{WORKER_ID}] ✅ Уведомление {notification['message_id']} отправлено")
                ch.basic_ack(delivery_tag=method.delivery_tag)
            else:
                logger.error(f"[{WORKER_ID}] ❌ Ошибка отправки {notification['message_id']}")
                # Отправляем в dead letter queue или пробуем позже
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                
        except Exception as e:
            logger.error(f"[{WORKER_ID}] Ошибка обработки: {e}")
            # Не подтверждаем, сообщение вернётся в очередь
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    
    def send_email(self, notification):
        """Симуляция отправки email"""
        # Здесь реальная логика отправки
        # Например, через SMTP или внешний API
        return True
    
    def start(self):
        """Запуск consumer'а"""
        self.channel.basic_consume(
            queue="notifications",
            on_message_callback=self.process_notification
        )
        
        logger.info(f"Worker {WORKER_ID} запущен и ждёт сообщения...")
        self.channel.start_consuming()
    
    def stop(self):
        """Остановка consumer'а"""
        logger.info(f"Worker {WORKER_ID} останавливается...")
        self.running = False
        if self.channel:
            self.channel.stop_consuming()
        if self.connection:
            self.connection.close()

def main():
    worker = NotificationWorker()
    
    def signal_handler(signum, frame):
        logger.info(f"Получен сигнал {signum}")
        worker.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    while True:
        try:
            worker.connect()
            worker.start()
        except AMQPConnectionError as e:
            logger.error(f"Ошибка подключения: {e}")
            logger.info("Переподключение через 5 секунд...")
            time.sleep(5)
        except Exception as e:
            logger.error(f"Неожиданная ошибка: {e}")
            time.sleep(5)

if __name__ == "__main__":
    main()