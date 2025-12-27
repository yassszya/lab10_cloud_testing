import subprocess
import time
import requests
import os


def check_docker():
    """Проверяем что Docker работает"""
    try:
        result = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            text=True,
            timeout=10
        )
        if result.returncode == 0:
            print("✅ Docker работает нормально")
            return True
        else:
            print(f"❌ Docker не работает: {result.stderr[:200]}")
            return False
    except Exception as e:
        print(f"❌ Ошибка проверки Docker: {e}")
        print("\n⚠️  Убедитесь что:")
        print("1. Docker Desktop установлен и запущен")
        print("2. Docker daemon работает")
        print("3. Вы запускаете от администратора (если нужно)")
        return False


def start_localstack():
    """Запускаем LocalStack через Docker Compose"""
    print("🚀 Запускаем LocalStack...")

    # Проверяем Docker
    if not check_docker():
        return False

    # 1. Останавливаем предыдущие контейнеры
    print("1️⃣ Останавливаем предыдущие контейнеры...")
    try:
        subprocess.run(
            ["docker-compose", "down"],
            capture_output=True,
            text=True,
            timeout=30
        )
    except:
        pass

    # 2. Пытаемся остановить контейнеры по имени
    try:
        subprocess.run(
            ["docker", "rm", "-f", "localstack_main"],
            capture_output=True,
            text=True
        )
    except:
        pass

    time.sleep(2)

    # 3. Запускаем LocalStack
    print("2️⃣ Запускаем LocalStack...")
    try:
        process = subprocess.Popen(
            ["docker-compose", "up", "-d"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )

        # Ждем завершения
        stdout, stderr = process.communicate(timeout=60)

        if process.returncode != 0:
            print(f"❌ Ошибка запуска:")
            print(stderr[:500])

            # Попробуем альтернативный способ
            print("\n🔄 Пробуем альтернативный способ запуска...")
            return start_localstack_direct()

    except subprocess.TimeoutExpired:
        print("⚠️  Запуск занимает больше времени чем ожидалось...")
        process.kill()
    except Exception as e:
        print(f"❌ Исключение: {e}")

    # 4. Ждем запуска
    print("3️⃣ Ждем запуска LocalStack (до 60 секунд)...")

    for i in range(60):
        try:
            # Пробуем разные эндпоинты
            endpoints = [
                "http://localhost:4566/_localstack/health",
                "http://localhost:4566/health",
                "http://localhost:4566/_aws/health"
            ]

            for endpoint in endpoints:
                try:
                    response = requests.get(endpoint, timeout=2)
                    if response.status_code == 200:
                        print(f"✅ LocalStack запущен! ({endpoint})")

                        # Проверяем сервисы
                        try:
                            data = response.json()
                            if isinstance(data, dict):
                                services = data.get('services', {})
                                print(f"📊 Сервисы: {list(services.keys())[:5]}...")
                        except:
                            pass

                        return True
                except:
                    continue

        except Exception as e:
            pass

        # Прогресс
        if (i + 1) % 10 == 0:
            print(f"   ...{i + 1} секунд")

        time.sleep(1)

    print("❌ LocalStack не запустился за 60 секунд")

    # Проверяем логи
    print("\n🔍 Проверяем логи контейнера...")
    try:
        result = subprocess.run(
            ["docker", "logs", "--tail", "20", "localstack_main"],
            capture_output=True,
            text=True
        )
        if result.stdout:
            print("📋 Последние логи:")
            print(result.stdout[:500])
    except:
        pass

    return False


def start_localstack_direct():
    """Запускаем LocalStack напрямую через docker run"""
    print("🔄 Запускаем LocalStack напрямую...")

    try:
        # Удаляем старый контейнер если есть
        subprocess.run(
            ["docker", "rm", "-f", "localstack_test"],
            capture_output=True,
            text=True
        )

        # Запускаем новый
        process = subprocess.Popen([
            "docker", "run", "-d",
            "--name", "localstack_test",
            "-p", "4566:4566",
            "-p", "4510-4559:4510-4559",
            "-e", "SERVICES=s3,sqs",
            "-e", "DEBUG=1",
            "-e", "AWS_DEFAULT_REGION=us-east-1",
            "localstack/localstack:latest"
        ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        stdout, stderr = process.communicate(timeout=30)

        if process.returncode == 0:
            print("✅ LocalStack запущен напрямую")

            # Ждем запуска
            for i in range(30):
                try:
                    response = requests.get("http://localhost:4566/health", timeout=2)
                    if response.status_code == 200:
                        print(f"✅ Сервисы доступны через {i + 1} секунд")
                        return True
                except:
                    pass
                time.sleep(1)

        print(f"❌ Ошибка: {stderr[:200]}")
        return False

    except Exception as e:
        print(f"❌ Исключение: {e}")
        return False


def stop_localstack():
    """Останавливаем LocalStack"""
    print("🛑 Останавливаем LocalStack...")

    commands = [
        ["docker-compose", "down"],
        ["docker", "rm", "-f", "localstack_main"],
        ["docker", "rm", "-f", "localstack_test"]
    ]

    for cmd in commands:
        try:
            subprocess.run(cmd, capture_output=True, text=True)
        except:
            pass

    print("✅ Все контейнеры LocalStack остановлены")


def check_localstack_status():
    """Проверяем статус LocalStack"""
    print("\n🔍 Проверяем статус LocalStack...")

    # Проверяем контейнеры
    try:
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=localstack"],
            capture_output=True,
            text=True
        )
        print("📦 Контейнеры LocalStack:")
        print(result.stdout if result.stdout else "  Нет запущенных контейнеров")
    except:
        print("  Не удалось проверить контейнеры")

    # Проверяем доступность
    endpoints = [
        ("/health", "Основной health-check"),
        ("/_localstack/health", "LocalStack health-check"),
        ("/_aws/health", "AWS health-check")
    ]

    for endpoint, description in endpoints:
        try:
            response = requests.get(f"http://localhost:4566{endpoint}", timeout=3)
            print(f"🌐 {description}: {response.status_code} {'✅' if response.status_code == 200 else '❌'}")
            if response.status_code == 200:
                try:
                    data = response.json()
                    if 'services' in data:
                        running = [k for k, v in data['services'].items() if v == 'running']
                        print(f"   🏃 Сервисы: {', '.join(running[:5])}" + ("..." if len(running) > 5 else ""))
                except:
                    pass
        except:
            print(f"🌐 {description}: ❌ недоступен")


if __name__ == "__main__":
    import sys

    print("=" * 60)
    print("🚀 МЕНЕДЖЕР LOCALSTACK")
    print("=" * 60)

    if len(sys.argv) > 1:
        command = sys.argv[1].lower()

        if command == "stop":
            stop_localstack()
        elif command == "status":
            check_localstack_status()
        elif command == "check":
            check_docker()
            check_localstack_status()
        elif command == "direct":
            start_localstack_direct()
        else:
            print(f"❌ Неизвестная команда: {command}")
            print("\nДоступные команды:")
            print("  python start_localstack_fixed.py          - Запустить LocalStack")
            print("  python start_localstack_fixed.py stop     - Остановить LocalStack")
            print("  python start_localstack_fixed.py status   - Проверить статус")
            print("  python start_localstack_fixed.py check    - Проверить Docker и LocalStack")
            print("  python start_localstack_fixed.py direct   - Запустить напрямую")
    else:
        # Запуск по умолчанию
        success = start_localstack()

        if success:
            # Даем дополнительное время на полный запуск
            print("\n⏳ Даем время на полный запуск сервисов...")
            time.sleep(5)
            check_localstack_status()

            print("\n" + "=" * 60)
            print("🎉 LOCALSTACK ГОТОВ К РАБОТЕ!")
            print("=" * 60)
            print("\nТеперь можете запустить:")
            print("  python cloud_client.py      - Тестировать S3/SQS")
            print("  python cloud_pipeline.py    - Запустить пайплайн")
            print("  python -m pytest tests/     - Запустить тесты")
        else:
            print("\n" + "=" * 60)
            print("❌ НЕ УДАЛОСЬ ЗАПУСТИТЬ LOCALSTACK")
            print("=" * 60)
            print("\nВозможные решения:")
            print("1. Убедитесь что Docker Desktop запущен")
            print("2. Попробуйте запустить от администратора")
            print("3. Проверьте порт 4566 (netstat -ano | findstr :4566)")
            print("4. Попробуйте: python start_localstack_fixed.py direct")