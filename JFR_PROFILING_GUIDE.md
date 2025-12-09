# Руководство по Java Flight Recorder (JFR) Profiling

## Введение

Java Flight Recorder (JFR) - это встроенный профилировщик JVM, который собирает диагностическую и профилирующую информацию о работающем Java приложении. JFR имеет минимальные накладные расходы (обычно < 1%) и может работать в production.

## Конфигурация JFR в Проекте

### Настройки JVM

Все три микросервиса настроены с JFR профилированием:

**Payments API (порт 9991):**
```bash
-XX:StartFlightRecording=disk=true,dumponexit=true,filename=/app/jfr/payments-api-recording.jfr,maxsize=250m,maxage=1h,settings=profile
-XX:FlightRecorderOptions=stackdepth=128
```

**Ledger Service (порт 9992):**
```bash
-XX:StartFlightRecording=disk=true,dumponexit=true,filename=/app/jfr/ledger-service-recording.jfr,maxsize=500m,maxage=2h,settings=profile
-XX:FlightRecorderOptions=stackdepth=128
```

**Balance Projection (порт 9993):**
```bash
-XX:StartFlightRecording=disk=true,dumponexit=true,filename=/app/jfr/balance-projection-recording.jfr,maxsize=250m,maxage=1h,settings=profile
-XX:FlightRecorderOptions=stackdepth=128
```

### Параметры JFR

| Параметр | Значение | Описание |
|----------|----------|----------|
| `disk=true` | Enabled | Записывает данные на диск (для долгих recording) |
| `dumponexit=true` | Enabled | Сохраняет recording при остановке JVM |
| `filename` | /app/jfr/*.jfr | Путь к файлу recording |
| `maxsize` | 250m / 500m | Максимальный размер recording файла |
| `maxage` | 1h / 2h | Максимальный возраст данных в circular buffer |
| `settings` | profile | Preset: profile (больше деталей) или default (меньше overhead) |
| `stackdepth` | 128 | Глубина stack traces |

---

## Доступ к JFR Recordings

### 1. Через Docker Volumes

Recordings автоматически сохраняются в локальные директории:

```bash
# Recordings
./jfr-recordings/payments-api/payments-api-recording.jfr
./jfr-recordings/ledger-service/ledger-service-recording.jfr
./jfr-recordings/balance-projection/balance-projection-recording.jfr

# Heap dumps (при OutOfMemoryError)
./heap-dumps/payments-api/payments-api-heap-dump.hprof
./heap-dumps/ledger-service/ledger-service-heap-dump.hprof
./heap-dumps/balance-projection/balance-projection-heap-dump.hprof

# GC logs
./logs/payments-api/gc-payments-api.log
./logs/ledger-service/gc-ledger-service.log
./logs/balance-projection/gc-balance-projection.log
```

### 2. Копирование из Контейнера

```bash
# Скопировать JFR recording
docker cp ledger-service:/app/jfr/ledger-service-recording.jfr ./

# Скопировать heap dump
docker cp ledger-service:/app/heapdumps/ledger-service-heap-dump.hprof ./

# Скопировать GC log
docker cp ledger-service:/app/logs/gc-ledger-service.log ./
```

---

## Создание On-Demand Recordings

### Через JDK Command Line Tools

```bash
# 1. Найти PID процесса внутри контейнера
docker exec ledger-service jcmd

# Вывод:
# 1 /app/app.jar

# 2. Создать новый recording на 60 секунд
docker exec ledger-service jcmd 1 JFR.start \
  name=my-recording \
  duration=60s \
  filename=/app/jfr/on-demand-recording.jfr \
  settings=profile

# 3. Проверить статус recording
docker exec ledger-service jcmd 1 JFR.check

# 4. Остановить recording раньше времени
docker exec ledger-service jcmd 1 JFR.stop name=my-recording

# 5. Dump текущего recording
docker exec ledger-service jcmd 1 JFR.dump \
  name=ledger-service-recording \
  filename=/app/jfr/snapshot.jfr

# 6. Скопировать на хост
docker cp ledger-service:/app/jfr/on-demand-recording.jfr ./
```

### JFR Settings Presets

**default** - минимальные накладные расходы (< 1%):
```bash
settings=default
```

**profile** - детальное профилирование (< 2%):
```bash
settings=profile
```

**Кастомная конфигурация:**
```bash
# Создать файл my-settings.jfc
# Использовать:
docker cp my-settings.jfc ledger-service:/app/
docker exec ledger-service jcmd 1 JFR.start \
  settings=/app/my-settings.jfc \
  filename=/app/jfr/custom-recording.jfr
```

---

## Анализ JFR Recordings

### 1. JDK Mission Control (рекомендуется)

**Установка:**
```bash
# macOS
brew install --cask jdk-mission-control

# Windows - скачать с:
# https://www.oracle.com/java/technologies/javase/products-jmc8-downloads.html

# Linux
# Скачать и распаковать tar.gz
```

**Открытие Recording:**
1. Запустить JMC: `jmc`
2. File → Open File → выбрать .jfr файл
3. Анализировать вкладки:
   - **Automated Analysis Results** - автоматические рекомендации
   - **Memory** - использование heap, GC events
   - **Threads** - блокировки, deadlocks, thread states
   - **Code** - hot methods, compilation
   - **I/O** - file и socket I/O operations
   - **Events** - все события в timeline

**Ключевые Insights:**

**Automated Analysis Results:**
- Warnings и recommendations
- Проблемы с performance
- Memory leaks
- GC issues

**Memory Tab:**
```
- Heap Usage Timeline - график heap memory
- GC Pause Times - длительность GC пауз
- Allocation by Class - какие классы аллоцируют больше всего
- Garbage Collections - детали каждой GC паузы
```

**Threads Tab:**
```
- Thread Timeline - визуализация состояний потоков
- Lock Instances - блокировки и их длительность
- Monitor Wait - ожидание на мониторах
- Thread Dump - снимок состояния потоков
```

**Code Tab:**
```
- Hot Methods - методы с максимальным CPU временем
- Call Tree - стек вызовов с временем
- Method Profiling - детальный анализ методов
```

---

### 2. jfr CLI Tool (командная строка)

```bash
# Вывести summary
jfr summary ledger-service-recording.jfr

# Вывод:
# Version: 2.1
# Chunks: 1
# Duration: 3600 s (1.0 h)
# Start: 2025-12-09 10:00:00 (UTC)
# End: 2025-12-09 11:00:00 (UTC)

# Вывести все события
jfr print ledger-service-recording.jfr

# Фильтрация по типу события
jfr print --events jdk.GarbageCollection ledger-service-recording.jfr

# Фильтрация по категории
jfr print --categories "Java Application" ledger-service-recording.jfr

# Экспорт в JSON
jfr print --json ledger-service-recording.jfr > recording.json

# Метаданные
jfr metadata ledger-service-recording.jfr
```

---

### 3. Анализ с jfr-report-tool

```bash
# Установка
npm install -g jfr-report-tool

# Генерация HTML отчета
jfr-report-tool ledger-service-recording.jfr -o report.html

# Открыть в браузере
open report.html  # macOS
xdg-open report.html  # Linux
start report.html  # Windows
```

---

## JMX Monitoring

### Подключение через JConsole

```bash
# Локально (если Java установлена)
jconsole localhost:9992  # Ledger Service

# Или выбрать из списка процессов
jconsole
```

**Доступные вкладки:**
- **Overview** - CPU, Heap, Threads, Classes
- **Memory** - Heap/Non-Heap memory pools
- **Threads** - Thread list, deadlock detection
- **Classes** - Loaded/Unloaded classes
- **VM Summary** - System properties, JVM args
- **MBeans** - JMX MBeans browser

### Подключение через VisualVM

```bash
# Установка
brew install --cask visualvm  # macOS

# Запуск
visualvm

# Подключение:
# File → Add JMX Connection
# Connection: localhost:9992
# Display name: Ledger Service
```

**Плагины для VisualVM:**
```bash
# Visual GC - визуализация GC
Tools → Plugins → Available Plugins → Visual GC

# Thread Inspector - анализ потоков
Tools → Plugins → Available Plugins → Thread Inspector
```

---

## Типичные Сценарии Анализа

### 1. CPU Profiling - Поиск Hot Spots

**Проблема:** Высокая загрузка CPU

**Анализ:**
1. Открыть recording в JMC
2. Code → Hot Methods
3. Отсортировать по "Self Time"
4. Найти методы с максимальным временем
5. Проверить Call Tree для context

**Пример вывода:**
```
Method                                      Self Time  Total Time
-------------------------------------------------------
com.ledger.service.LedgerService.write()     35%        45%
org.postgresql.jdbc.PgStatement.execute()    20%        25%
com.fasterxml.jackson.JsonParser.parse()     15%        18%
```

**Действия:**
- Оптимизировать методы с высоким Self Time
- Проверить вызовы БД (N+1 queries?)
- Оптимизировать сериализацию JSON

---

### 2. Memory Leak Detection

**Проблема:** Heap memory постоянно растет, частые Full GC

**Анализ:**
1. Memory → Garbage Collections
   - Проверить частоту Old Generation GC
   - Если Full GC не освобождает память - leak!

2. Memory → Allocation by Class
   - Найти классы с максимальной аллокацией
   - Проверить, освобождаются ли объекты

**Пример подозрительной аллокации:**
```
Class                          Allocations  Total Size
-----------------------------------------------------
byte[]                         1,234,567    2.5 GB
java.lang.String               987,654      500 MB
com.ledger.model.JournalEntry  45,678       120 MB
```

**Дополнительно - Heap Dump:**
```bash
# Создать heap dump
docker exec ledger-service jcmd 1 GC.heap_dump /app/heapdumps/leak-investigation.hprof

# Скопировать
docker cp ledger-service:/app/heapdumps/leak-investigation.hprof ./

# Анализировать в Eclipse MAT
```

**В Eclipse MAT:**
1. Leak Suspects Report
2. Histogram - сортировать по Retained Heap
3. Dominator Tree - кто держит ссылки
4. Path to GC Roots - цепочка ссылок

---

### 3. GC Tuning

**Проблема:** Длинные GC паузы, влияющие на latency

**Анализ:**
1. Memory → Garbage Collections
2. Проверить:
   - Pause Times (должны быть < 200ms для G1GC)
   - GC Frequency (не слишком часто?)
   - Promotion Rate (Old Gen растет быстро?)

**Метрики:**
```
GC Type         Count  Avg Pause  Max Pause  Total Time
--------------------------------------------------------
Young GC        1,234  15ms       45ms       18.5s
Old GC          12     180ms      350ms      2.2s
Full GC         2      1.2s       1.5s       2.4s
```

**Проблемы и решения:**

**Частые Young GC:**
```bash
# Увеличить Young Generation
-XX:NewRatio=2  # 1/3 heap для Young Gen
-XX:G1NewSizePercent=30
```

**Долгие Old GC:**
```bash
# Более агрессивный concurrent marking
-XX:InitiatingHeapOccupancyPercent=35  # было 45
-XX:G1ReservePercent=15  # было 10
```

**Частые Full GC:**
```bash
# Увеличить heap
-Xmx4096m  # было 2048m
# Или уменьшить allocation rate (оптимизация кода)
```

---

### 4. Thread Contention

**Проблема:** Низкая пропускная способность при наличии свободного CPU

**Анализ:**
1. Threads → Monitor Wait
2. Threads → Lock Instances
3. Найти блокировки с высоким wait time

**Пример:**
```
Monitor                                    Wait Count  Total Wait Time
--------------------------------------------------------------------
java.util.concurrent.locks.ReentrantLock   5,432       45s
com.ledger.IdempotencyStore                2,345       12s
```

**Действия:**
- Уменьшить область synchronized блоков
- Использовать более granular locks
- Рассмотреть lock-free структуры данных
- Проверить database connection pool size

---

### 5. I/O Bottlenecks

**Проблема:** Низкая throughput, несмотря на низкий CPU

**Анализ:**
1. I/O → File Read/Write
2. I/O → Socket Read/Write
3. Найти медленные I/O операции

**Пример:**
```
Operation                          Count    Avg Duration  Total Time
-------------------------------------------------------------------
Socket Read (PostgreSQL)           12,345   15ms          185s
Socket Write (Kafka)               8,765    8ms           70s
File Read (logs)                   543      2ms           1s
```

**Действия:**
- Database: добавить индексы, connection pooling
- Kafka: batch size, linger.ms tuning
- File I/O: async logging, buffering

---

## GC Log Analysis

### Чтение GC Logs

```bash
# Просмотр GC log
tail -f ./logs/ledger-service/gc-ledger-service.log
```

**Пример записи:**
```
[2025-12-09T10:15:23.456+0000][info][gc] GC(123) Pause Young (Normal) (G1 Evacuation Pause)
[2025-12-09T10:15:23.456+0000][info][gc] GC(123) Using 4 workers of 8 for evacuation
[2025-12-09T10:15:23.471+0000][info][gc] GC(123) Pause Young (Normal) (G1 Evacuation Pause) 512M->256M(2048M) 15.234ms
```

**Что смотреть:**
- **Pause time** - длительность паузы (< 200ms хорошо)
- **Before->After** - освобожденная память (512M->256M)
- **Heap size** - текущий размер heap (2048M)
- **GC reason** - почему произошла GC

### Анализ с GCEasy

```bash
# Загрузить на https://gceasy.io/
# Или использовать локально:

# 1. Установить GCViewer
git clone https://github.com/chewiebug/GCViewer.git
cd GCViewer
mvn clean package
java -jar target/gcviewer-*.jar

# 2. Открыть GC log
# File → Open File → выбрать gc-ledger-service.log

# 3. Анализировать графики:
# - Full GC Events - частота Full GC
# - GC Times - длительность пауз
# - Throughput - процент времени вне GC
# - Heap Usage - занятость heap
```

---

## Continuous Profiling в Production

### Pyroscope Integration

```yaml
# docker-compose.yml (добавить сервис)
pyroscope:
  image: pyroscope/pyroscope:latest
  ports:
    - "4040:4040"
  volumes:
    - pyroscope-data:/var/lib/pyroscope
  networks:
    - ledger-network
```

```bash
# Добавить в Dockerfile JFR streaming
-XX:StartFlightRecording=dumponexit=false,disk=false,filename=/app/jfr/continuous.jfr,maxsize=100m,settings=profile
```

### Async Profiler (для CPU profiling)

```bash
# Скачать async-profiler
wget https://github.com/jvm-profiling-tools/async-profiler/releases/download/v2.9/async-profiler-2.9-linux-x64.tar.gz
tar -xzf async-profiler-2.9-linux-x64.tar.gz

# Профилировать CPU (60 секунд)
docker exec ledger-service /profiler/profiler.sh -d 60 -f /app/flamegraph.html 1

# Скопировать flamegraph
docker cp ledger-service:/app/flamegraph.html ./

# Открыть в браузере
open flamegraph.html
```

---

## Best Practices

### 1. Production Profiling

**DO:**
- Используйте JFR с `settings=default` (< 1% overhead)
- Continuous recording с circular buffer (maxage=1h)
- Автоматический dump при OOM (`dumponexit=true`)
- Heap dumps только при необходимости (большие)

**DON'T:**
- Не используйте `settings=profile` в production 24/7
- Не создавайте слишком частые snapshots
- Не забывайте про disk space для recordings

### 2. Recording Management

```bash
# Автоматическая очистка старых recordings (cron)
find ./jfr-recordings -name "*.jfr" -mtime +7 -delete

# Архивирование важных recordings
tar -czf recordings-2025-12-09.tar.gz ./jfr-recordings/
```

### 3. Alerting на Основе JFR

```yaml
# prometheus-alerts.yml
- alert: LongGCPause
  expr: jvm_gc_pause_seconds_max > 1.0
  for: 5m
  annotations:
    summary: "Long GC pause detected - check JFR recording"
    action: "Download JFR recording and analyze in JMC"
```

---

## Troubleshooting

### JFR Recording не создается

```bash
# Проверить, что JFR включен
docker exec ledger-service java -XX:+PrintFlagsFinal | grep FlightRecorder

# Проверить права на директорию
docker exec ledger-service ls -la /app/jfr/

# Проверить логи JVM при старте
docker logs ledger-service | grep -i "flight recorder"
```

### Не могу подключиться по JMX

```bash
# Проверить порт
docker exec ledger-service netstat -tulpn | grep 9992

# Проверить JMX properties
docker exec ledger-service jcmd 1 VM.system_properties | grep jmx

# Проверить firewall
telnet localhost 9992
```

### Recording слишком большой

```bash
# Уменьшить maxsize
-XX:StartFlightRecording=maxsize=100m  # было 500m

# Уменьшить maxage
-XX:StartFlightRecording=maxage=30m  # было 2h

# Использовать default settings
-XX:StartFlightRecording=settings=default  # было profile
```

---

## Полезные Ресурки

**Официальная документация:**
- JFR: https://docs.oracle.com/en/java/javase/17/jfapi/
- JMC: https://www.oracle.com/java/technologies/jdk-mission-control.html

**Инструменты:**
- JDK Mission Control: https://www.oracle.com/java/technologies/javase/products-jmc8-downloads.html
- async-profiler: https://github.com/jvm-profiling-tools/async-profiler
- GCEasy: https://gceasy.io/
- Eclipse MAT: https://www.eclipse.org/mat/

**Статьи:**
- "Java Flight Recorder" by Gunnar Morling
- "Profiling Java Applications with JFR" by Baeldung
- "G1GC Tuning" by Oracle

---

## Заключение

JFR - это мощный инструмент для анализа production проблем с минимальными накладными расходами. Используйте:

1. **Continuous recording** с maxage для захвата инцидентов
2. **On-demand recording** для детального анализа
3. **JMC** для визуального анализа recordings
4. **GC logs** для tuning сборщика мусора
5. **Heap dumps** для memory leak investigation

С JFR вы можете:
- Найти CPU bottlenecks
- Обнаружить memory leaks
- Оптимизировать GC
- Анализировать thread contention
- Профилировать I/O операции

Все без значительного влияния на production!

---

*Документ создан: 2025-12-09*
*Версия: 1.0*