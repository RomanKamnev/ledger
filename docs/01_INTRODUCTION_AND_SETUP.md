# 📘 Часть 1: Введение и Установка

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)

---

## 📋 Содержание

1. [Что это за приложение](#что-это-за-приложение)
2. [Для кого это руководство](#для-кого-это-руководство)
3. [Что вы узнаете](#что-вы-узнаете)
4. [Требования к системе](#требования-к-системе)
5. [Установка](#установка)
6. [Быстрый старт](#быстрый-старт)
7. [Проверка работы](#проверка-работы)
8. [Первый тестовый перевод](#первый-тестовый-перевод)

---

## 1. Что это за приложение

### Краткое описание

Это **учебная платежная платформа корпоративного уровня**, которая демонстрирует, как построить финтех приложение с использованием современных паттернов и технологий.

**Простыми словами:** Это система для переводов денег между счетами, похожая на то, как работают Stripe, PayPal или банковские приложения.

### Зачем это нужно?

В реальных финансовых системах нельзя просто взять и:
- ❌ Обновить баланс в базе данных
- ❌ Надеяться, что все пройдет хорошо
- ❌ Игнорировать возможные ошибки

Нужно гарантировать:
- ✅ **Консистентность** - балансы всегда корректны
- ✅ **Аудит** - все операции записываются в неизменяемый журнал
- ✅ **Идемпотентность** - повторные запросы не создают дубликатов
- ✅ **Компенсация** - откат при ошибках
- ✅ **Масштабируемость** - работа под нагрузкой

### Ключевые возможности

1. **Переводы денег** между счетами
2. **Immutable ledger** - неизменяемый журнал всех транзакций
3. **SAGA паттерн** - распределенные транзакции с компенсацией
4. **Change Data Capture (CDC)** - синхронизация балансов через Debezium
5. **Идемпотентность** - защита от дубликатов
6. **Rate limiting** - защита от перегрузки
7. **Circuit breaker** - защита от каскадных отказов
8. **Мониторинг** - Prometheus + Grafana

---

## 2. Для кого это руководство

### Это руководство для вас, если вы:

- 👨‍💻 **Начинающий backend разработчик**
  - Хотите понять микросервисы на практике
  - Изучаете Spring Boot
  - Интересуетесь финтех системами

- 🎓 **Студент**
  - Изучаете распределенные системы
  - Пишете курсовую/дипломную работу
  - Готовитесь к собеседованиям

- 🔄 **Опытный разработчик** (но новичок в event-driven архитектуре)
  - Переходите с монолита на микросервисы
  - Хотите освоить SAGA паттерн
  - Интересуетесь CDC и event sourcing

- 🧪 **QA / DevOps инженер**
  - Хотите понять, как тестировать микросервисы
  - Нужны примеры нагрузочного тестирования
  - Интересуетесь мониторингом и оптимизацией

### Что НЕ требуется знать

- ❌ Глубокое знание Kubernetes (все команды приведены)
- ❌ Опыт работы с Kafka (объясню с нуля)
- ❌ Знание Debezium (разберем пошагово)
- ❌ Scala для Gatling тестов (готовые примеры)

### Что ЖЕЛАТЕЛЬНО знать

- ✅ Базовые знания Java (уровень Junior)
- ✅ Понимание HTTP/REST API
- ✅ Базовые SQL запросы
- ✅ Работа с командной строкой (bash)
- ✅ Понимание Docker (на уровне `docker run`)

---

## 3. Что вы узнаете

После прохождения этого руководства вы будете понимать:

### Архитектурные паттерны:

| Паттерн | Что это | Зачем нужно |
|---------|---------|-------------|
| **Microservices** | Разбиение приложения на независимые сервисы | Масштабируемость, независимый деплой |
| **Event-Driven** | Взаимодействие через события в Kafka | Слабая связанность (loose coupling) |
| **SAGA** | Распределенные транзакции через события | Консистентность без 2PC |
| **CQRS** | Разделение команд и запросов | Оптимизация чтения/записи |
| **Event Sourcing** | Журнал событий как source of truth | Полный аудит, восстановление состояния |
| **Outbox Pattern** | Надежная публикация событий | At-least-once delivery |

### Технологии:

- ✅ **Spring Boot** - Java фреймворк для микросервисов
- ✅ **Apache Kafka** - распределенный брокер сообщений
- ✅ **PostgreSQL** - реляционная база данных
- ✅ **Debezium** - Change Data Capture (CDC)
- ✅ **Kubernetes (Minikube)** - оркестрация контейнеров
- ✅ **Docker** - контейнеризация
- ✅ **Prometheus** - сбор метрик
- ✅ **Grafana** - визуализация метрик
- ✅ **Gatling** - нагрузочное тестирование

### Практические навыки:

- ✅ Проектирование микросервисов
- ✅ Работа с Kafka
- ✅ Обеспечение консистентности данных
- ✅ Написание unit и integration тестов
- ✅ Нагрузочное тестирование
- ✅ Мониторинг и оптимизация JVM
- ✅ Деплой в Kubernetes
- ✅ Troubleshooting распределенных систем

---

## 4. Требования к системе

### Минимальные требования

| Компонент | Минимум | Рекомендуется |
|-----------|---------|---------------|
| **CPU** | 4 cores | 8 cores |
| **RAM** | 8 GB | 16 GB |
| **Disk** | 20 GB свободно | 50 GB |
| **OS** | Linux, macOS, Windows (WSL2) | Linux/macOS |

### Необходимое ПО

**Обязательно:**
```bash
# 1. Docker
docker --version
# Должно быть: >= 20.10

# 2. kubectl (Kubernetes CLI)
kubectl version --client
# Должно быть: >= 1.24

# 3. Minikube
minikube version
# Должно быть: >= 1.28

# 4. Java JDK
java -version
# Должно быть: >= 17

# 5. Maven
mvn -version
# Должно быть: >= 3.8
```

**Опционально (для разработки):**
```bash
# 6. Git
git --version

# 7. curl (обычно уже установлен)
curl --version

# 8. jq (для работы с JSON)
jq --version
```

---

## 5. Установка

### Шаг 1: Установка Docker

**Linux (Ubuntu/Debian):**
```bash
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
sudo usermod -aG docker $USER
newgrp docker
```

**macOS:**
```bash
# Скачайте Docker Desktop с:
# https://www.docker.com/products/docker-desktop
```

**Windows:**
```bash
# Установите WSL2, затем Docker Desktop:
# https://docs.docker.com/desktop/windows/install/
```

**Проверка:**
```bash
docker run hello-world
```

---

### Шаг 2: Установка kubectl

**Linux:**
```bash
curl -LO "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
chmod +x kubectl
sudo mv kubectl /usr/local/bin/
```

**macOS:**
```bash
brew install kubectl
```

**Windows (WSL2):**
```bash
curl -LO "https://dl.k8s.io/release/v1.28.0/bin/windows/amd64/kubectl.exe"
```

**Проверка:**
```bash
kubectl version --client
```

---

### Шаг 3: Установка Minikube

**Linux:**
```bash
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube-linux-amd64 /usr/local/bin/minikube
```

**macOS:**
```bash
brew install minikube
```

**Windows:**
```bash
# Скачайте installer:
# https://minikube.sigs.k8s.io/docs/start/
```

**Проверка:**
```bash
minikube version
```

---

### Шаг 4: Установка Java 17

**Linux (Ubuntu/Debian):**
```bash
sudo apt update
sudo apt install openjdk-17-jdk
```

**macOS:**
```bash
brew install openjdk@17
```

**Проверка:**
```bash
java -version
# Должно быть: openjdk version "17.x.x"
```

---

### Шаг 5: Установка Maven

**Linux:**
```bash
sudo apt update
sudo apt install maven
```

**macOS:**
```bash
brew install maven
```

**Проверка:**
```bash
mvn -version
```

---

### Шаг 6: Клонирование репозитория

```bash
# Клонируем проект
git clone <repository-url>
cd ledger

# Проверяем структуру
ls -la
```

**Должны увидеть:**
```
payments-api/
ledger-service/
balance-projection/
k8s/
load-tests/
docker-compose.yml
start.sh
...
```

---

## 6. Быстрый старт

### Вариант 1: Docker Compose (Самый простой)

**Запуск всех сервисов:**
```bash
# 1. Запуск
./start.sh

# Что происходит:
# - Запускается PostgreSQL
# - Запускается Kafka + Zookeeper
# - Запускается Redis
# - Компилируются все 3 микросервиса
# - Запускаются микросервисы
# - Настраивается Debezium CDC
```

**Ожидание готовности (1-2 минуты):**
```bash
# Проверка статуса
docker-compose ps

# Все сервисы должны быть "Up"
```

---

### Вариант 2: Kubernetes (Minikube)

**Шаг 1: Запуск Minikube**
```bash
# Запуск с достаточными ресурсами
minikube start --cpus=4 --memory=8192 --disk-size=20g

# Проверка
minikube status
```

**Шаг 2: Деплой приложения**
```bash
# Быстрый деплой (free tier - без CockroachDB)
./deploy-sharded-free.sh

# Что происходит:
# - Создается namespace ledger-platform
# - Деплоится PostgreSQL с persistent volume
# - Деплоится Kafka + Zookeeper
# - Деплоится Redis
# - Компилируются и деплоятся микросервисы
# - Настраивается Debezium
```

**Шаг 3: Ожидание готовности (2-3 минуты)**
```bash
# Проверка статуса подов
kubectl get pods -n ledger-platform

# Все поды должны быть Running
```

**Шаг 4: Port forwarding (для доступа извне)**
```bash
# Payments API (8081)
kubectl port-forward -n ledger-platform svc/payments-api 8081:8080 &

# Ledger Service (8082)
kubectl port-forward -n ledger-platform svc/ledger-service 8082:8080 &

# Balance Projection (8083)
kubectl port-forward -n ledger-platform svc/balance-projection 8083:8080 &
```

---

## 7. Проверка работы

### Шаг 1: Проверка здоровья сервисов

**Payments API:**
```bash
curl http://localhost:8081/actuator/health
```

**Ожидаемый ответ:**
```json
{
  "status": "UP",
  "components": {
    "diskSpace": {"status": "UP"},
    "ping": {"status": "UP"},
    "kafka": {"status": "UP"}
  }
}
```

**Ledger Service:**
```bash
curl http://localhost:8082/actuator/health
```

**Balance Projection:**
```bash
curl http://localhost:8083/actuator/health
```

**Все должны вернуть:** `{"status":"UP"}`

---

### Шаг 2: Проверка Kafka топиков

```bash
# Для Docker Compose:
docker exec -it kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# Для Kubernetes:
kubectl exec -it kafka-0 -n ledger-platform -- \
  kafka-topics --list --bootstrap-server localhost:9092
```

**Должны увидеть топики:**
```
payments.transfer.command
ledger.posted
ledger.compensation.request
balance.updated
```

---

### Шаг 3: Проверка базы данных

```bash
# Для Docker Compose:
docker exec -it postgres psql -U ledger_user -d ledger_db

# Для Kubernetes:
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db
```

**Проверка таблиц:**
```sql
\dt

-- Должны быть:
-- journal_entries
-- transactions
-- idempotency_records
-- account_balances
```

**Выход:**
```sql
\q
```

---

### Шаг 4: Проверка метрик Prometheus

```bash
# Проверка метрик Payments API
curl http://localhost:8081/actuator/prometheus | grep jvm_memory

# Должны увидеть множество метрик
```

---

## 8. Первый тестовый перевод

### Шаг 1: Создание тестовых счетов (если нужно)

```bash
# Подключаемся к базе
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db
```

```sql
-- Создаем счета с начальными балансами
INSERT INTO account_balances (account_id, balance, currency, version)
VALUES
  ('ACC001', 1000.00, 'USD', 0),
  ('ACC002', 500.00, 'USD', 0)
ON CONFLICT (account_id) DO NOTHING;

-- Проверяем
SELECT * FROM account_balances;

-- Выход
\q
```

---

### Шаг 2: Отправка запроса на перевод

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "my-first-transfer-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "My first test transfer"
  }'
```

**Ожидаемый ответ:**
```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "ACCEPTED",
  "message": "Transfer request accepted for processing"
}
```

**HTTP статус:** `202 ACCEPTED`

---

### Шаг 3: Проверка журнала транзакций

```bash
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db
```

```sql
-- Проверяем записи в журнале
SELECT
  transaction_id,
  account_id,
  entry_type,
  amount,
  description,
  created_at
FROM journal_entries
WHERE idempotency_key = 'my-first-transfer-001'
ORDER BY created_at;
```

**Ожидаемый результат:**
```
transaction_id           | account_id | entry_type | amount | description
-------------------------|------------|------------|--------|-------------------
123e4567-e89b-12d3...   | ACC001     | DEBIT      | 100.00 | Transfer to ACC002
123e4567-e89b-12d3...   | ACC002     | CREDIT     | 100.00 | Transfer from ACC001
```

**Объяснение:**
- **DEBIT** - списание со счета ACC001 (минус 100)
- **CREDIT** - зачисление на счет ACC002 (плюс 100)

Это **double-entry bookkeeping** (двойная запись) - основа всех финансовых систем!

---

### Шаг 4: Проверка балансов

```sql
-- Проверяем обновленные балансы
SELECT
  account_id,
  balance,
  currency,
  version,
  updated_at
FROM account_balances
WHERE account_id IN ('ACC001', 'ACC002')
ORDER BY account_id;
```

**Ожидаемый результат:**
```
account_id | balance | currency | version | updated_at
-----------|---------|----------|---------|------------
ACC001     | 900.00  | USD      | 1       | 2025-12-10...
ACC002     | 600.00  | USD      | 1       | 2025-12-10...
```

**Объяснение:**
- ACC001: было 1000, стало 900 (перевели 100)
- ACC002: было 500, стало 600 (получили 100)
- version увеличился (optimistic locking)

---

### Шаг 5: Проверка через Balance Projection API

```bash
# Проверяем баланс ACC001
curl http://localhost:8083/api/v1/balance/ACC001

# Проверяем баланс ACC002
curl http://localhost:8083/api/v1/balance/ACC002
```

**Ожидаемый ответ:**
```json
{
  "account_id": "ACC001",
  "balance": 900.00,
  "currency": "USD",
  "last_updated": "2025-12-10T10:30:45Z"
}
```

---

### Шаг 6: Проверка идемпотентности

**Повторяем ТОТ ЖЕ запрос:**
```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "my-first-transfer-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "My first test transfer"
  }'
```

**Ожидаемый ответ:**
```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "ALREADY_PROCESSED",
  "message": "This request was already processed"
}
```

**HTTP статус:** `200 OK` (не 202!)

**Важно:**
- ✅ Баланс НЕ изменился (остался 900 и 600)
- ✅ Дубликат транзакции НЕ создан
- ✅ Система защищена от повторных запросов

---

## 9. Что дальше?

### ✅ Вы успешно:
- Установили все необходимое ПО
- Запустили платежную платформу
- Проверили работу всех компонентов
- Сделали первый тестовый перевод
- Убедились в идемпотентности

### ➡️ Следующие шаги:

1. **[Изучите архитектуру →](./02_ARCHITECTURE_AND_COMPONENTS.md)**
   - Как устроена система
   - Взаимодействие компонентов
   - Схема базы данных

2. **[Разберите SAGA паттерн →](./03_PAYMENT_FLOW_AND_SAGA.md)**
   - Пошаговый разбор перевода
   - Механизм компенсации
   - Обработка ошибок

3. **[Запустите тесты →](./04_TESTING_GUIDE.md)**
   - Unit и integration тесты
   - Нагрузочное тестирование
   - Интерпретация результатов

---

## 10. Troubleshooting

### Проблема: Сервисы не запускаются

**Проверка логов (Docker Compose):**
```bash
docker-compose logs payments-api
docker-compose logs ledger-service
docker-compose logs balance-projection
```

**Проверка логов (Kubernetes):**
```bash
kubectl logs -f payments-api-xxx -n ledger-platform
kubectl logs -f ledger-service-xxx -n ledger-platform
```

---

### Проблема: Kafka не доступна

```bash
# Проверка статуса Kafka
kubectl get pods -n ledger-platform | grep kafka

# Если pod не Running, проверьте ресурсы
minikube ssh
free -h  # Должно быть достаточно памяти
```

---

### Проблема: База данных не доступна

```bash
# Проверка PVC (Persistent Volume Claim)
kubectl get pvc -n ledger-platform

# Проверка pod
kubectl describe pod postgres-0 -n ledger-platform
```

---

### Проблема: Port forwarding не работает

```bash
# Убить старые процессы
pkill -f "port-forward"

# Запустить заново
kubectl port-forward -n ledger-platform svc/payments-api 8081:8080
```

---

### Полный список проблем и решений

**См. [Часть 6: Troubleshooting →](./06_TROUBLESHOOTING.md)**

---

## 11. Полезные команды

### Docker Compose

```bash
# Запуск
docker-compose up -d

# Остановка
docker-compose down

# Перезапуск сервиса
docker-compose restart payments-api

# Логи
docker-compose logs -f payments-api

# Очистка всего
docker-compose down -v
```

---

### Kubernetes (Minikube)

```bash
# Статус кластера
minikube status

# Статус подов
kubectl get pods -n ledger-platform

# Логи
kubectl logs -f pod-name -n ledger-platform

# Рестарт деплоймента
kubectl rollout restart deployment payments-api -n ledger-platform

# Удаление namespace (полная очистка)
kubectl delete namespace ledger-platform
```

---

### База данных

```bash
# Подключение
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db

# Полезные SQL команды
\dt                    # Список таблиц
\d table_name         # Структура таблицы
\q                    # Выход
```

---

### Kafka

```bash
# Список топиков
kubectl exec -it kafka-0 -n ledger-platform -- \
  kafka-topics --list --bootstrap-server localhost:9092

# Чтение сообщений из топика
kubectl exec -it kafka-0 -n ledger-platform -- \
  kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic payments.transfer.command \
  --from-beginning
```

---

## 📌 Следующий раздел

**Готовы узнать, как все устроено внутри?**

➡️ **[Часть 2: Архитектура и Компоненты →](./02_ARCHITECTURE_AND_COMPONENTS.md)**

---

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)