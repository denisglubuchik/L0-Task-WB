import json
import random
import string
import time
from datetime import datetime, timezone
from uuid import uuid4
from confluent_kafka import Producer, KafkaException
from faker import Faker

# Инициализация Faker для генерации случайных данных
fake = Faker()

class KafkaMessageGenerator:
    def __init__(self, bootstrap_servers='localhost:9092', topic='orders'):
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'python-producer',
            'message.timeout.ms': 5000,  # Таймаут 5 секунд
            'socket.timeout.ms': 10000,   # Таймаут сокета 10 секунд
        }
        self.producer = Producer(self.conf)
        self.topic = topic
        self.message_count = 0
        
    def delivery_report(self, err, msg):
        """Callback для отчетов о доставке"""
        self.message_count += 1
        if err is not None:
            print(f'❌ Сообщение {self.message_count} не доставлено: {err}')
        else:
            print(f'✅ Сообщение {self.message_count} доставлено в топик {msg.topic()} [{msg.partition()}]')
    
    def generate_order_uid(self):
        """Генерация случайного order_uid"""
        return f"{uuid4().hex[:20]}test"
    
    def generate_track_number(self):
        """Генерация случайного track_number"""
        prefix = random.choice(['WBILM', 'WBTEST', 'TRACK', 'SHIP'])
        return f"{prefix}{random.randint(100000, 999999)}"
    
    def generate_delivery_data(self):
        """Генерация данных доставки"""
        return {
            "name": fake.name(),
            "phone": f"+{random.randint(1, 999)}{random.randint(1000000, 9999999)}",
            "zip": str(random.randint(10000, 99999)),
            "city": fake.city(),
            "address": fake.street_address(),
            "region": fake.state(),
            "email": fake.email()
        }
    
    def generate_payment_data(self, transaction_id):
        """Генерация данных оплаты"""
        return {
            "transaction": transaction_id,
            "request_id": "",
            "currency": random.choice(['USD', 'EUR', 'RUB', 'GBP']),
            "provider": random.choice(['wbpay', 'paypal', 'stripe', 'bank']),
            "amount": random.randint(100, 10000),
            "payment_dt": int(time.time()) - random.randint(0, 86400),
            "bank": random.choice(['alpha', 'sber', 'tinkoff', 'vtb']),
            "delivery_cost": random.randint(100, 2000),
            "goods_total": random.randint(50, 5000),
            "custom_fee": random.randint(0, 100)
        }
    
    def generate_item(self, track_number):
        """Генерация одного товара"""
        return {
            "chrt_id": random.randint(1000000, 9999999),
            "track_number": track_number,
            "price": random.randint(100, 1000),
            "rid": f"{uuid4().hex[:16]}test",
            "name": random.choice(['Mascaras', 'Lipstick', 'Foundation', 'Eyeshadow', 'Blush']),
            "sale": random.randint(0, 70),
            "size": str(random.randint(0, 5)),
            "total_price": random.randint(50, 800),
            "nm_id": random.randint(1000000, 9999999),
            "brand": random.choice(['Vivienne Sabo', 'Maybelline', 'L\'Oreal', 'MAC', 'NYX']),
            "status": random.choice([202, 200, 201, 400, 500])
        }
    
    def generate_items(self, track_number, count=None):
        """Генерация списка товаров"""
        if count is None:
            count = random.randint(1, 5)
        
        return [self.generate_item(track_number) for _ in range(count)]
    
    def generate_message(self):
        """Генерация полного сообщения"""
        order_uid = self.generate_order_uid()
        track_number = self.generate_track_number()
        
        message = {
            "order_uid": order_uid,
            "track_number": track_number,
            "entry": random.choice(['WBIL', 'TEST', 'ENTRY', 'MAIN']),
            "delivery": self.generate_delivery_data(),
            "payment": self.generate_payment_data(order_uid),
            "items": self.generate_items(track_number),
            "locale": random.choice(['en', 'ru', 'de', 'fr']),
            "internal_signature": "",
            "customer_id": f"customer_{random.randint(1000, 9999)}",
            "delivery_service": random.choice(['meest', 'ups', 'fedex', 'dhl']),
            "shardkey": str(random.randint(0, 9)),
            "sm_id": random.randint(1, 100),
            "date_created": datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            "oof_shard": str(random.randint(0, 3))
        }
        
        return message
    
    def send_message(self, message):
        """Отправка сообщения в Kafka"""
        try:
            message_str = json.dumps(message)
            self.producer.produce(
                self.topic, 
                key=message['order_uid'], 
                value=message_str,
                callback=self.delivery_report
            )
            # Обрабатываем события
            self.producer.poll(0)
            print(f"📤 Сообщение отправлено в очередь: {message['order_uid']}")
            return True
        except Exception as e:
            print(f"❌ Ошибка отправки: {e}")
            return False
    
    def generate_and_send_messages(self, count=10, delay=1):
        """Генерация и отправка нескольких сообщений"""
        print(f"🎯 Начинаю генерацию {count} сообщений...")
        
        for i in range(count):
            message = self.generate_message()
            success = self.send_message(message)
            if success:
                print(f"📝 Сгенерировано сообщение {i+1}/{count}")
            else:
                print(f"⚠️  Не удалось отправить сообщение {i+1}/{count}")
            
            if delay > 0 and i < count - 1:
                time.sleep(delay)
        
        # Ждем доставки всех сообщений
        print("⏳ Ожидаю доставки сообщений...")
        self.producer.flush(timeout=10)
        print("✅ Все сообщения обработаны")
    
    def close(self):
        """Закрытие соединения с Kafka"""
        self.producer.flush()

def test_kafka_connection(bootstrap_servers):
    """Тестирование подключения к Kafka"""
    print(f"🔍 Тестирую подключение к {bootstrap_servers}...")
    try:
        # Простая проверка с помощью сокета
        if ':' in bootstrap_servers:
            host, port = bootstrap_servers.split(':')
            port = int(port)
        else:
            host, port = bootstrap_servers, 9092
        
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        result = sock.connect_ex((host, port))
        sock.close()
        
        if result == 0:
            print(f"✅ Подключение к {host}:{port} успешно")
            return True
        else:
            print(f"❌ Не удалось подключиться к {host}:{port}")
            return False
    except Exception as e:
        print(f"❌ Ошибка при тестировании подключения: {e}")
        return False

def main():
    # Настройки - попробуем разные варианты
    KAFKA_SERVERS_OPTIONS = [
        'localhost:9092',
        '127.0.0.1:9092',
        'kafka:9092'  # для Docker
    ]
    
    TOPIC = 'orders'
    MESSAGE_COUNT = 3
    DELAY_SECONDS = 1
    
    # Проверяем доступность Kafka
    available_servers = None
    for server in KAFKA_SERVERS_OPTIONS:
        if test_kafka_connection(server):
            available_servers = server
            break
    
    if not available_servers:
        print("🚫 Kafka не доступна. Запустите Kafka или укажите правильный адрес.")
        print("ℹ️  Запустите Kafka командой: docker-compose up -d")
        print("ℹ️  Или укажите адрес вручную в настройках")
        return
    
    print(f"🎯 Использую сервер: {available_servers}")
    
    # Создание генератора
    generator = KafkaMessageGenerator(
        bootstrap_servers=available_servers,
        topic=TOPIC
    )
    
    try:
        generator.generate_and_send_messages(
            count=MESSAGE_COUNT,
            delay=DELAY_SECONDS
        )
        print("🎉 Все сообщения успешно отправлены!")
        
    except KeyboardInterrupt:
        print("\n⏹️ Прервано пользователем")
    except Exception as e:
        print(f"💥 Произошла ошибка: {e}")
    finally:
        generator.close()

if __name__ == "__main__":
    import socket  # Добавляем импорт для тестирования подключения
    main()