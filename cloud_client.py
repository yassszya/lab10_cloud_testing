import boto3
import pandas as pd
import json
from io import StringIO, BytesIO
import os


class CloudDataClient:
    def __init__(self, use_localstack=True):
        self.use_localstack = use_localstack
        self.setup_clients()

    def setup_clients(self):
        """Настраиваем клиенты для AWS сервисов"""
        if self.use_localstack:
            # Используем LocalStack для локального тестирования
            endpoint_url = 'http://localhost:4566'
            config = {
                'aws_access_key_id': 'test',
                'aws_secret_access_key': 'test',
                'region_name': 'us-east-1'
            }

            self.s3_client = boto3.client('s3', endpoint_url=endpoint_url, **config)
            self.sqs_client = boto3.client('sqs', endpoint_url=endpoint_url, **config)
        else:
            # Используем реальные AWS сервисы
            self.s3_client = boto3.client('s3')
            self.sqs_client = boto3.client('sqs')

    # S3 операции

    def create_bucket(self, bucket_name):
        """Создаем S3 bucket"""
        try:
            if self.use_localstack:
                self.s3_client.create_bucket(Bucket=bucket_name)
            else:
                self.s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={'LocationConstraint': 'us-east-1'}
                )
            print(f"✅ Bucket '{bucket_name}' создан")
            return True
        except Exception as e:
            print(f"❌ Ошибка создания bucket: {e}")
            return False

    def upload_csv_to_s3(self, dataframe, bucket_name, file_key):
        """Загружаем DataFrame в S3 как CSV"""
        try:
            # Конвертируем DataFrame в CSV
            csv_buffer = StringIO()
            dataframe.to_csv(csv_buffer, index=False, encoding='utf-8')

            # Для бинарного режима используем BytesIO
            csv_bytes = csv_buffer.getvalue().encode('utf-8')

            # Загружаем в S3
            self.s3_client.put_object(
                Bucket=bucket_name,
                Key=file_key,
                Body=csv_bytes,
                ContentType='text/csv'
            )
            print(f"✅ Файл '{file_key}' загружен в S3")
            return True
        except Exception as e:
            print(f"❌ Ошибка загрузки в S3: {e}")
            return False

    def download_csv_from_s3(self, bucket_name, file_key):
        """Скачиваем CSV из S3 и возвращаем DataFrame"""
        try:
            response = self.s3_client.get_object(Bucket=bucket_name, Key=file_key)
            csv_content = response['Body'].read().decode('utf-8')
            dataframe = pd.read_csv(StringIO(csv_content))
            print(f"✅ Файл '{file_key}' скачан из S3")
            return dataframe
        except Exception as e:
            print(f"❌ Ошибка скачивания из S3: {e}")
            return None

    def list_bucket_files(self, bucket_name):
        """Получаем список файлов в bucket"""
        try:
            response = self.s3_client.list_objects_v2(Bucket=bucket_name)
            if 'Contents' in response:
                files = [obj['Key'] for obj in response['Contents']]
                print(f"📁 Файлы в bucket '{bucket_name}': {files}")
                return files
            else:
                print(f"📁 Bucket '{bucket_name}' пуст")
                return []
        except Exception as e:
            print(f"❌ Ошибка получения списка файлов: {e}")
            return []

    def delete_bucket(self, bucket_name):
        """Удаляем bucket (только для LocalStack)"""
        try:
            # Удаляем все объекты в bucket
            objects = self.s3_client.list_objects_v2(Bucket=bucket_name)
            if 'Contents' in objects:
                for obj in objects['Contents']:
                    self.s3_client.delete_object(Bucket=bucket_name, Key=obj['Key'])

            # Удаляем bucket
            self.s3_client.delete_bucket(Bucket=bucket_name)
            print(f"✅ Bucket '{bucket_name}' удален")
            return True
        except Exception as e:
            print(f"⚠️ Не удалось удалить bucket: {e}")
            return False

    # SQS операции

    def create_queue(self, queue_name):
        """Создаем SQS очередь"""
        try:
            response = self.sqs_client.create_queue(
                QueueName=queue_name,
                Attributes={
                    'DelaySeconds': '0',
                    'MessageRetentionPeriod': '86400'
                }
            )
            queue_url = response['QueueUrl']
            print(f"✅ Очередь '{queue_name}' создана: {queue_url}")
            return queue_url
        except Exception as e:
            print(f"❌ Ошибка создания очереди: {e}")
            return None

    def get_queue_url(self, queue_name):
        """Получаем URL очереди по имени"""
        try:
            response = self.sqs_client.get_queue_url(QueueName=queue_name)
            return response['QueueUrl']
        except:
            return None

    def send_message(self, queue_url, message_body):
        """Отправляем сообщение в SQS очередь"""
        try:
            response = self.sqs_client.send_message(
                QueueUrl=queue_url,
                MessageBody=json.dumps(message_body)
            )
            print(f"✅ Сообщение отправлено")
            return response['MessageId']
        except Exception as e:
            print(f"❌ Ошибка отправки сообщения: {e}")
            return None

    def receive_messages(self, queue_url, max_messages=10):
        """Получаем сообщения из SQS очереди"""
        try:
            response = self.sqs_client.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=5,
                AttributeNames=['All']
            )
            messages = []
            if 'Messages' in response:
                for msg in response['Messages']:
                    try:
                        message_body = json.loads(msg['Body'])
                    except:
                        message_body = msg['Body']

                    messages.append({
                        'body': message_body,
                        'receipt_handle': msg['ReceiptHandle'],
                        'message_id': msg['MessageId']
                    })
                print(f"✅ Получено {len(messages)} сообщений")
            else:
                print("📭 Нет новых сообщений")
            return messages
        except Exception as e:
            print(f"❌ Ошибка получения сообщений: {e}")
            return []

    def delete_message(self, queue_url, receipt_handle):
        """Удаляем сообщение из очереди"""
        try:
            self.sqs_client.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=receipt_handle
            )
            print("✅ Сообщение удалено из очереди")
            return True
        except Exception as e:
            print(f"❌ Ошибка удаления сообщения: {e}")
            return False

    def purge_queue(self, queue_url):
        """Очищаем очередь"""
        try:
            self.sqs_client.purge_queue(QueueUrl=queue_url)
            print("✅ Очередь очищена")
        except Exception as e:
            print(f"⚠️ Не удалось очистить очередь: {e}")

    def delete_queue(self, queue_url):
        """Удаляем очередь"""
        try:
            self.sqs_client.delete_queue(QueueUrl=queue_url)
            print("✅ Очередь удалена")
        except Exception as e:
            print(f"⚠️ Не удалось удалить очередь: {e}")


# Пример использования
if __name__ == "__main__":
    print("🔧 Тестируем CloudDataClient...")

    try:
        # Создаем клиент для локального тестирования
        client = CloudDataClient(use_localstack=True)

        # Тестируем S3
        print("\n📦 Тестируем S3 операции...")
        bucket_created = client.create_bucket("test-bucket-123")

        if bucket_created:
            # Создаем тестовые данные
            test_data = pd.DataFrame({
                'id': [1, 2, 3, 4, 5],
                'name': ['Alice', 'Bob', 'Charlie', 'David', 'Eve'],
                'value': [100, 200, 300, 400, 500]
            })

            # Загружаем данные
            upload_success = client.upload_csv_to_s3(test_data, "test-bucket-123", "test-data.csv")

            if upload_success:
                # Получаем список файлов
                files = client.list_bucket_files("test-bucket-123")

                # Скачиваем данные
                downloaded_data = client.download_csv_from_s3("test-bucket-123", "test-data.csv")
                if downloaded_data is not None:
                    print(f"📊 Скачанные данные:\n{downloaded_data}")

        # Тестируем SQS
        print("\n📨 Тестируем SQS операции...")
        queue_url = client.create_queue("test-queue-123")

        if queue_url:
            # Отправляем несколько сообщений
            messages = [
                {"type": "test", "data": "Первое сообщение", "value": 1},
                {"type": "test", "data": "Второе сообщение", "value": 2},
                {"type": "alert", "data": "Важное уведомление", "priority": "high"}
            ]

            message_ids = []
            for msg in messages:
                msg_id = client.send_message(queue_url, msg)
                if msg_id:
                    message_ids.append(msg_id)

            print(f"📤 Отправлено {len(message_ids)} сообщений")

            # Получаем сообщения
            received_messages = client.receive_messages(queue_url, max_messages=5)

            # Обрабатываем и удаляем сообщения
            for msg in received_messages:
                print(f"📥 Получено: {msg['body']}")
                client.delete_message(queue_url, msg['receipt_handle'])

            # Очищаем очередь
            client.purge_queue(queue_url)

            # Удаляем очередь (опционально)
            client.delete_queue(queue_url)

        # Удаляем тестовый bucket (опционально)
        if bucket_created:
            client.delete_bucket("test-bucket-123")

        print("\n🎉 Все тесты завершены успешно!")

    except Exception as e:
        print(f"❌ Критическая ошибка: {e}")
        import traceback

        traceback.print_exc()