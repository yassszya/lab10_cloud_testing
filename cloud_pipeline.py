import pandas as pd
from datetime import datetime, date
import time
import random
import json
from cloud_client import CloudDataClient


class CloudDataPipeline:
    def __init__(self, use_localstack=True):
        self.client = CloudDataClient(use_localstack)
        self.setup_infrastructure()

    def setup_infrastructure(self):
        """Создаем необходимую инфраструктуру"""
        print("🏗️ Настраиваем облачную инфраструктуру...")

        # Создаем S3 bucket для сырых данных
        self.raw_bucket = "raw-data-bucket"
        self.client.create_bucket(self.raw_bucket)

        # Создаем S3 bucket для обработанных данных
        self.processed_bucket = "processed-data-bucket"
        self.client.create_bucket(self.processed_bucket)

        # Создаем SQS очередь для уведомлений
        self.notification_queue = self.client.create_queue("data-processing-queue")

        print("✅ Инфраструктура настроена")
        return True

    def generate_sample_data(self, num_records=100):
        """Генерируем тестовые данные"""
        print(f"📊 Генерируем {num_records} тестовых записей...")

        departments = ['IT', 'HR', 'Finance', 'Marketing', 'Sales', 'Operations']
        first_names = ['Alex', 'Maria', 'John', 'Anna', 'Mike', 'Julia', 'David', 'Sarah']
        last_names = ['Smith', 'Johnson', 'Brown', 'Davis', 'Wilson', 'Taylor', 'Clark']

        data = []
        for i in range(num_records):
            first_name = random.choice(first_names)
            last_name = random.choice(last_names)
            department = random.choice(departments)
            salary = random.randint(30000, 120000)
            join_year = random.randint(2018, 2023)
            join_month = random.randint(1, 12)
            join_day = random.randint(1, 28)

            record = {
                'employee_id': f"EMP{str(i + 1).zfill(4)}",
                'first_name': first_name,
                'last_name': last_name,
                'department': department,
                'salary': salary,
                'join_date': f'{join_year}-{join_month:02d}-{join_day:02d}',
                'performance_score': round(random.uniform(1.0, 5.0), 2),
                'projects_completed': random.randint(1, 20)
            }
            data.append(record)

        dataframe = pd.DataFrame(data)
        print(f"✅ Сгенерировано {len(dataframe)} записей")
        return dataframe

    def upload_raw_data(self, dataframe, filename):
        """Загружаем сырые данные в S3"""
        print(f"📤 Загружаем сырые данные в {self.raw_bucket}...")

        success = self.client.upload_csv_to_s3(
            dataframe, self.raw_bucket, f"raw/{filename}"
        )

        if success and self.notification_queue:
            # Отправляем уведомление о новой загрузке
            notification = {
                'event_type': 'RAW_DATA_UPLOADED',
                'bucket': self.raw_bucket,
                'filename': f"raw/{filename}",
                'timestamp': datetime.now().isoformat(),
                'record_count': len(dataframe)
            }
            self.client.send_message(self.notification_queue, notification)

        return success

    def process_data(self, input_filename, output_filename):
        """Обрабатываем данные: чистим и обогащаем"""
        print(f"🔄 Обрабатываем данные: {input_filename} -> {output_filename}")

        # Скачиваем сырые данные
        raw_data = self.client.download_csv_from_s3(
            self.raw_bucket, f"raw/{input_filename}"
        )

        if raw_data is None:
            print("❌ Не удалось загрузить данные для обработки")
            return False

        # Преобразуем данные
        processed_data = raw_data.copy()

        # 1. Добавляем вычисляемые поля
        processed_data['full_name'] = processed_data['first_name'] + ' ' + processed_data['last_name']

        processed_data['salary_category'] = pd.cut(
            processed_data['salary'],
            bins=[0, 50000, 80000, 100000, float('inf')],
            labels=['Low', 'Medium', 'High', 'Very High']
        )

        # 2. Вычисляем стаж работы
        current_year = datetime.now().year
        processed_data['join_date'] = pd.to_datetime(processed_data['join_date'])
        processed_data['experience_years'] = current_year - processed_data['join_date'].dt.year

        # 3. Очищаем данные
        processed_data['first_name'] = processed_data['first_name'].str.strip()
        processed_data['last_name'] = processed_data['last_name'].str.strip()

        # 4. Добавляем бонус на основе производительности
        processed_data['performance_bonus'] = processed_data.apply(
            lambda row: row['salary'] * 0.1 if row['performance_score'] >= 4.0
            else row['salary'] * 0.05 if row['performance_score'] >= 3.0
            else 0,
            axis=1
        )

        # 5. Добавляем агрегированные метрики по отделам
        dept_stats = processed_data.groupby('department').agg({
            'salary': ['mean', 'min', 'max', 'count'],
            'performance_score': 'mean',
            'experience_years': 'mean',
            'projects_completed': 'sum'
        }).round(2)

        # Упрощаем имена колонок
        dept_stats.columns = [
            'avg_salary', 'min_salary', 'max_salary', 'employee_count',
            'avg_performance', 'avg_experience', 'total_projects'
        ]
        dept_stats = dept_stats.reset_index()

        # Добавляем оценку эффективности отдела
        dept_stats['efficiency_score'] = (
                dept_stats['avg_performance'] * dept_stats['total_projects'] /
                dept_stats['employee_count']
        ).round(2)

        print(f"✅ Данные обработаны. Получено {len(processed_data)} записей")

        # Сохраняем обработанные данные
        success1 = self.client.upload_csv_to_s3(
            processed_data, self.processed_bucket, f"processed/{output_filename}"
        )

        success2 = self.client.upload_csv_to_s3(
            dept_stats, self.processed_bucket, f"stats/department_stats.csv"
        )

        if success1 and success2 and self.notification_queue:
            # Отправляем уведомление об обработке
            notification = {
                'event_type': 'DATA_PROCESSED',
                'input_file': input_filename,
                'output_file': output_filename,
                'timestamp': datetime.now().isoformat(),
                'record_count': len(processed_data),
                'departments_count': len(dept_stats)
            }
            self.client.send_message(self.notification_queue, notification)

        return success1 and success2

    def monitor_queue(self, duration_seconds=30):
        """Мониторим очередь сообщений"""
        print(f"👀 Мониторим очередь в течение {duration_seconds} секунд...")

        if not self.notification_queue:
            print("❌ Очередь не создана")
            return 0

        start_time = time.time()
        messages_processed = 0

        while time.time() - start_time < duration_seconds:
            messages = self.client.receive_messages(self.notification_queue, max_messages=5)

            for msg in messages:
                message_body = msg['body']
                print(f"\n📨 Получено сообщение: {message_body['event_type']}")

                # Обрабатываем разные типы сообщений
                if message_body['event_type'] == 'RAW_DATA_UPLOADED':
                    print(f"   📊 Новые данные: {message_body['filename']}")
                    print(f"   📈 Записей: {message_body['record_count']}")
                    print(f"   🕐 Время: {message_body['timestamp']}")

                elif message_body['event_type'] == 'DATA_PROCESSED':
                    print(f"   ✅ Обработаны данные: {message_body['input_file']} -> {message_body['output_file']}")
                    print(f"   📊 Записей: {message_body['record_count']}")
                    print(f"   🏢 Отделов: {message_body.get('departments_count', 'N/A')}")
                    print(f"   🕐 Время: {message_body['timestamp']}")

                # Удаляем обработанное сообщение
                self.client.delete_message(self.notification_queue, msg['receipt_handle'])
                messages_processed += 1

            if not messages:
                # Нет сообщений, ждем
                time.sleep(2)
            else:
                time.sleep(1)  # Быстрая обработка если есть сообщения

        print(f"\n✅ Обработано сообщений: {messages_processed}")
        return messages_processed

    def run_full_pipeline(self, num_records=50):
        """Запускаем полный пайплайн"""
        print("🚀 Запускаем полный облачный пайплайн...")

        try:
            # 1. Генерируем тестовые данные
            sample_data = self.generate_sample_data(num_records)

            # 2. Загружаем сырые данные
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            input_filename = f"employees_{timestamp}.csv"
            upload_success = self.upload_raw_data(sample_data, input_filename)

            if not upload_success:
                print("❌ Не удалось загрузить сырые данные")
                return False

            # 3. Обрабатываем данные
            output_filename = f"processed_employees_{timestamp}.csv"
            process_success = self.process_data(input_filename, output_filename)

            if not process_success:
                print("❌ Не удалось обработать данные")
                return False

            # 4. Мониторим очередь (кратко)
            print("\n📡 Запускаем мониторинг очереди...")
            self.monitor_queue(15)

            # 5. Показываем результаты
            print("\n" + "=" * 60)
            print("📊 РЕЗУЛЬТАТЫ ПАЙПЛАЙНА:")
            print("=" * 60)

            raw_files = self.client.list_bucket_files(self.raw_bucket)
            processed_files = self.client.list_bucket_files(self.processed_bucket)

            print(f"\n📁 Сырые данные в '{self.raw_bucket}':")
            for file in raw_files:
                print(f"   • {file}")

            print(f"\n📁 Обработанные данные в '{self.processed_bucket}':")
            for file in processed_files:
                print(f"   • {file}")

            # Показываем пример обработанных данных
            if any("processed_employees" in f for f in processed_files):
                processed_data = self.client.download_csv_from_s3(
                    self.processed_bucket, f"processed/{output_filename}"
                )
                if processed_data is not None:
                    print(f"\n📈 Пример обработанных данных (первые 5 строк):")
                    print(processed_data.head())

            print("\n" + "=" * 60)
            print("🎉 Пайплайн завершен успешно!")
            print("=" * 60)

            return True

        except Exception as e:
            print(f"\n❌ Ошибка при выполнении пайплайна: {e}")
            import traceback
            traceback.print_exc()
            return False


# Пример использования
if __name__ == "__main__":
    print("🔧 ЗАПУСК ОБЛАЧНОГО ПАЙПЛАЙНА")
    print("=" * 60)

    try:
        # Запускаем пайплайн с LocalStack
        pipeline = CloudDataPipeline(use_localstack=True)

        # Спрашиваем количество записей
        import sys

        if len(sys.argv) > 1:
            try:
                num_records = int(sys.argv[1])
            except:
                num_records = 30
        else:
            num_records = 30

        print(f"📊 Будет обработано {num_records} записей")

        # Запускаем пайплайн
        success = pipeline.run_full_pipeline(num_records)

        if success:
            print("\n✅ Пайплайн выполнен успешно!")
        else:
            print("\n❌ Пайплайн завершился с ошибками")

    except KeyboardInterrupt:
        print("\n\n🛑 Пайплайн прерван пользователем")
    except Exception as e:
        print(f"\n❌ Критическая ошибка: {e}")