import pytest
import pandas as pd
import time
import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cloud_client import CloudDataClient
from cloud_pipeline import CloudDataPipeline
import subprocess
import requests


class TestCloudPipeline:
    @classmethod
    def setup_class(cls):
        """Подготовка перед всеми тестами"""
        # Проверяем и запускаем LocalStack
        cls.start_localstack_if_needed()

    @staticmethod
    def start_localstack_if_needed():
        """Запускаем LocalStack если он не запущен"""
        try:
            response = requests.get("http://localhost:4566/_localstack/health", timeout=5)
            if response.status_code == 200:
                data = response.json()
                if data.get('services', {}).get('s3') == 'running':
                    print("✅ LocalStack уже запущен")
                    return
        except:
            pass

        print("🔄 Запускаем LocalStack...")
        try:
            # Останавливаем если что-то запущено
            subprocess.run(["docker-compose", "down"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            # Запускаем
            process = subprocess.Popen(
                ["docker-compose", "up", "-d"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )
            process.wait()

            # Ждем запуска
            for i in range(30):
                try:
                    response = requests.get("http://localhost:4566/_localstack/health", timeout=2)
                    if response.status_code == 200:
                        data = response.json()
                        if data.get('services', {}).get('s3') == 'running':
                            print("✅ LocalStack запущен")
                            return
                except:
                    pass
                time.sleep(1)

            print("⚠️ LocalStack не запустился за 30 секунд")
        except Exception as e:
            print(f"⚠️ Ошибка при запуске LocalStack: {e}")

    def setup_method(self):
        """Подготовка перед каждым тестом"""
        self.client = CloudDataClient(use_localstack=True)
        self.pipeline = CloudDataPipeline(use_localstack=True)
        time.sleep(2)  # Даем время на инициализацию

    def teardown_method(self):
        """Очистка после каждого теста"""
        # Очищаем тестовые bucket'ы
        try:
            test_buckets = ["test-s3-bucket", "raw-data-bucket", "processed-data-bucket"]
            for bucket in test_buckets:
                try:
                    self.client.delete_bucket(bucket)
                except:
                    pass
        except:
            pass

    def test_s3_operations(self):
        """Тестируем операции с S3"""
        # Создаем тестовый bucket
        bucket_name = "test-s3-bucket"
        assert self.client.create_bucket(bucket_name)

        # Загружаем тестовые данные
        test_data = pd.DataFrame({
            'id': [1, 2, 3, 4, 5],
            'name': ['Test1', 'Test2', 'Test3', 'Test4', 'Test5'],
            'value': [10.5, 20.3, 30.7, 40.1, 50.9]
        })

        assert self.client.upload_csv_to_s3(test_data, bucket_name, "test.csv")

        # Проверяем что файл загружен
        files = self.client.list_bucket_files(bucket_name)
        assert "test.csv" in files

        # Скачиваем и проверяем данные
        downloaded_data = self.client.download_csv_from_s3(bucket_name, "test.csv")
        assert downloaded_data is not None
        assert len(downloaded_data) == 5
        assert list(downloaded_data.columns) == ['id', 'name', 'value']
        assert downloaded_data['id'].tolist() == [1, 2, 3, 4, 5]

    def test_sqs_operations(self):
        """Тестируем операции с SQS"""
        # Создаем тестовую очередь
        queue_url = self.client.create_queue("test-sqs-queue")
        assert queue_url is not None

        # Отправляем сообщение
        test_message = {"test": "data", "value": 123, "nested": {"key": "value"}}
        message_id = self.client.send_message(queue_url, test_message)
        assert message_id is not None

        # Получаем сообщение
        messages = self.client.receive_messages(queue_url)
        assert len(messages) == 1
        assert messages[0]['body'] == test_message

        # Удаляем сообщение
        assert self.client.delete_message(queue_url, messages[0]['receipt_handle'])

        # Проверяем что очередь пуста
        messages_after = self.client.receive_messages(queue_url)
        assert len(messages_after) == 0

        # Очищаем очередь
        self.client.purge_queue(queue_url)

        # Удаляем очередь
        self.client.delete_queue(queue_url)

    def test_data_generation(self):
        """Тестируем генерацию тестовых данных"""
        data = self.pipeline.generate_sample_data(15)
        assert data is not None
        assert len(data) == 15
        assert 'employee_id' in data.columns
        assert 'first_name' in data.columns
        assert 'last_name' in data.columns
        assert 'department' in data.columns
        assert 'salary' in data.columns
        assert 'join_date' in data.columns
        assert 'performance_score' in data.columns
        assert 'projects_completed' in data.columns

        # Проверяем что зарплаты в разумных пределах
        assert data['salary'].min() >= 30000
        assert data['salary'].max() <= 120000

        # Проверяем производительность
        assert data['performance_score'].min() >= 1.0
        assert data['performance_score'].max() <= 5.0

        # Проверяем уникальность ID
        assert data['employee_id'].nunique() == 15

    def test_data_processing(self):
        """Тестируем обработку данных"""
        # Генерируем тестовые данные
        raw_data = self.pipeline.generate_sample_data(10)

        # Загружаем сырые данные
        assert self.pipeline.upload_raw_data(raw_data, "test_processing.csv")

        # Даем время на отправку сообщения
        time.sleep(1)

        # Обрабатываем данные
        success = self.pipeline.process_data("test_processing.csv", "test_processed.csv")
        assert success

        # Проверяем что обработанные данные созданы
        time.sleep(2)  # Даем время на загрузку
        processed_files = self.client.list_bucket_files(self.pipeline.processed_bucket)

        # Проверяем наличие файлов
        has_processed = any("test_processed.csv" in f for f in processed_files)
        has_stats = any("department_stats.csv" in f for f in processed_files)

        assert has_processed or has_stats, f"Файлы не найдены. Доступные: {processed_files}"

    def test_pipeline_integration(self):
        """Интеграционный тест всего пайплайна"""
        # Запускаем пайплайн с малым количеством данных
        print("🔄 Запускаем упрощенный пайплайн для теста...")

        # Создаем минимальную инфраструктуру
        assert self.pipeline.setup_infrastructure()

        # Генерируем немного данных
        sample_data = self.pipeline