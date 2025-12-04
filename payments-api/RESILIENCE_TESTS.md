# Resilience4j Tests Documentation

Комплексные интеграционные тесты для всех паттернов устойчивости (resilience patterns), реализованных в Payments API.

## Обзор тестовых классов

### 1. PaymentControllerRateLimiterTest
**Цель**: Проверка Rate Limiter на уровне REST API

**Что тестируется:**
- ✅ Запросы в пределах лимита (100 req/s) принимаются с HTTP 202
- ✅ Запросы, превышающие лимит, отклоняются с HTTP 429 TOO_MANY_REQUESTS
- ✅ Fallback метод `rateLimitFallback()` корректно возвращает ошибку
- ✅ Структура ответа при rate limiting содержит правильные поля

**Конфигурация для тестов:**
```yaml
resilience4j.ratelimiter.instances.payment-api:
  limit-for-period: 5          # Снижено до 5 для тестов
  limit-refresh-period: 1s
  timeout-duration: 0s         # Немедленный отказ при превышении
```

**Запуск:**
```bash
mvn test -Dtest=PaymentControllerRateLimiterTest
```

---

### 2. PaymentCommandServiceCircuitBreakerTest
**Цель**: Проверка Circuit Breaker для защиты от сбоев Kafka

**Что тестируется:**
- ✅ Circuit Breaker открывается после достижения порога failures (50% из 10 вызовов)
- ✅ Fallback метод `fallbackSendCommand()` вызывается когда Circuit Breaker OPEN
- ✅ Автоматический переход в HALF_OPEN после wait duration (2s)
- ✅ Закрытие Circuit Breaker после успешных вызовов в HALF_OPEN состоянии
- ✅ Circuit Breaker остается CLOSED при успешных вызовах

**Конфигурация для тестов:**
```yaml
resilience4j.circuitbreaker.instances.kafka-producer:
  sliding-window-size: 10                    # Окно из 10 вызовов
  minimum-number-of-calls: 5                 # Минимум 5 вызовов для расчета
  failure-rate-threshold: 50                 # Открытие при 50% failures
  wait-duration-in-open-state: 2s            # Ожидание 2с перед HALF_OPEN
  permitted-number-of-calls-in-half-open-state: 3  # 3 пробных вызова
  automatic-transition-from-open-to-half-open-enabled: true
```

**Тестовые сценарии:**
1. **Открытие CB**: 6 неудачных вызовов → CB открывается
2. **Fallback**: Вызов при OPEN CB → возврат SERVICE_UNAVAILABLE
3. **Переход в HALF_OPEN**: Через 2s CB автоматически переходит в HALF_OPEN
4. **Закрытие CB**: 3 успешных вызова в HALF_OPEN → CB закрывается
5. **Успешная работа**: 10 успешных вызовов → CB остается CLOSED

**Запуск:**
```bash
mvn test -Dtest=PaymentCommandServiceCircuitBreakerTest
```

---

### 3. PaymentCommandServiceBulkheadTest
**Цель**: Проверка Bulkhead для ограничения concurrent операций

**Что тестируется:**
- ✅ Bulkhead разрешает до 50 concurrent вызовов (5 в тестах)
- ✅ Вызовы, превышающие лимит, отклоняются
- ✅ Fallback метод `fallbackSendCommand()` вызывается при заполненном Bulkhead
- ✅ Permits освобождаются после завершения вызовов

**Конфигурация для тестов:**
```yaml
resilience4j.bulkhead.instances.payment-operations:
  max-concurrent-calls: 5      # Снижено до 5 для тестов
  max-wait-duration: 0ms       # Немедленный отказ без ожидания
```

**Тестовые сценарии:**
1. **Concurrent вызовы**: 5 параллельных вызовов → все выполняются успешно
2. **Превышение лимита**: Заполнение 5 слотов + 6-й вызов → 6-й отклоняется
3. **Fallback**: Вызов при заполненном Bulkhead → возврат SERVICE_UNAVAILABLE
4. **Освобождение permits**: После завершения вызовов → все 5 permits доступны

**Технические детали:**
- Использует `CountDownLatch` для синхронизации concurrent операций
- `ExecutorService` с fixed thread pool для параллельных вызовов
- Медленные mock операции (500ms-2s) для имитации нагрузки

**Запуск:**
```bash
mvn test -Dtest=PaymentCommandServiceBulkheadTest
```

---

## Запуск всех тестов

### Все Resilience4j тесты:
```bash
mvn test -Dtest=*Resilience*,*RateLimiter*,*CircuitBreaker*,*Bulkhead*
```

### Все тесты payments-api:
```bash
cd payments-api
mvn test
```

### С подробным выводом:
```bash
mvn test -X
```

---

## Зависимости для тестирования

### Maven Dependencies (pom.xml):
```xml
<!-- Spring Boot Test -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-test</artifactId>
    <scope>test</scope>
</dependency>

<!-- Kafka Test -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka-test</artifactId>
    <scope>test</scope>
</dependency>

<!-- Awaitility для асинхронных проверок -->
<dependency>
    <groupId>org.awaitility</groupId>
    <artifactId>awaitility</artifactId>
    <version>4.2.0</version>
    <scope>test</scope>
</dependency>
```

---

## Архитектура тестов

### 1. Rate Limiter Tests (WebMvcTest)
```
User Request → MockMvc → PaymentController (@RateLimiter)
                              ↓
                         Rate Limiter Check
                              ↓
                    ┌─────────┴──────────┐
                   5+         Exceeded
                    ↓                    ↓
            Mock Service          rateLimitFallback()
                    ↓                    ↓
               HTTP 202             HTTP 429
```

### 2. Circuit Breaker Tests (SpringBootTest)
```
Test → PaymentCommandService (@CircuitBreaker)
              ↓
         Circuit Breaker State Machine
              ↓
    ┌─────────┼─────────┐
  CLOSED  HALF_OPEN   OPEN
    ↓         ↓         ↓
 Execute   Test     Fallback
    ↓         ↓         ↓
  Kafka    Kafka    SERVICE_UNAVAILABLE
```

### 3. Bulkhead Tests (SpringBootTest)
```
Concurrent Calls (1-50) → Bulkhead (Semaphore)
                               ↓
                   ┌───────────┴────────────┐
              Available                  Full
                   ↓                         ↓
            Execute in                 fallbackSendCommand()
            caller thread                     ↓
                   ↓                   SERVICE_UNAVAILABLE
                Kafka
```

---

## Ожидаемые результаты

### ✅ Успешное выполнение тестов:
```
[INFO] Results:
[INFO]
[INFO] Tests run: 15, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
```

### Покрытие тестами:
- **Rate Limiter**: 3 теста
- **Circuit Breaker**: 5 тестов
- **Bulkhead**: 4 теста
- **Fallback методы**: Все покрыты

---

## Troubleshooting

### Проблема: Тесты Circuit Breaker падают с timeout
**Решение**: Увеличьте wait-duration-in-open-state или используйте Awaitility с большим timeout

### Проблема: Bulkhead тесты нестабильны
**Решение**: Убедитесь что `max-wait-duration: 0ms` для немедленного отказа без ожидания

### Проблема: Rate Limiter тесты пропускают больше запросов
**Решение**: Проверьте что между тестами Rate Limiter сбрасывается (изоляция тестов)

---

## Мониторинг resilience patterns

### Actuator endpoints:
```bash
# Health check с Circuit Breaker status
curl http://localhost:8081/actuator/health

# Metrics для Rate Limiter
curl http://localhost:8081/actuator/metrics/resilience4j.ratelimiter.available.permissions

# Metrics для Circuit Breaker
curl http://localhost:8081/actuator/metrics/resilience4j.circuitbreaker.state

# Metrics для Bulkhead
curl http://localhost:8081/actuator/metrics/resilience4j.bulkhead.available.concurrent.calls
```

---

## Best Practices

1. **Изоляция тестов**: Каждый тест сбрасывает состояние (reset/clear)
2. **Realistic scenarios**: Mock операции имитируют реальные задержки
3. **Асинхронность**: Используйте Awaitility для проверки состояний
4. **Thread safety**: Используйте CountDownLatch для синхронизации
5. **Cleanup**: Всегда освобождайте ресурсы (ExecutorService.shutdown)

---

## Связанные файлы

- **Код**: `PaymentController.java`, `PaymentCommandService.java`
- **Конфигурация**: `application.yml`
- **Зависимости**: `pom.xml`
- **Модели**: `TransferRequest.java`, `TransferResponse.java`, `TransferCommand.java`