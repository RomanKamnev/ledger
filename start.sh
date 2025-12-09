#!/bin/bash

################################################################################
# Скрипт запуска платежной платформы с Ledger Journal
# Версия: 1.0
# Дата: 2025-12-09
################################################################################

set -e  # Остановка при ошибке

# Цвета для вывода
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Функция для логирования
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Функция для проверки требований
check_requirements() {
    log_info "Проверка системных требований..."

    # Проверка Docker
    if ! command -v docker &> /dev/null; then
        log_error "Docker не установлен. Установите Docker: https://docs.docker.com/get-docker/"
        exit 1
    fi
    log_success "Docker найден: $(docker --version)"

    # Проверка Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        log_error "Docker Compose не установлен. Установите Docker Compose: https://docs.docker.com/compose/install/"
        exit 1
    fi
    log_success "Docker Compose найден: $(docker-compose --version)"

    # Проверка свободных портов
    log_info "Проверка доступности портов..."
    PORTS=(5432 9092 2181 8080 8081 8082 8083 8084 9090 3000)
    for port in "${PORTS[@]}"; do
        if lsof -Pi :$port -sTCP:LISTEN -t >/dev/null 2>&1 ; then
            log_warning "Порт $port уже занят. Остановите процесс или измените порт в docker-compose.yml"
        fi
    done
}

# Функция для остановки существующих контейнеров
stop_existing() {
    log_info "Остановка существующих контейнеров..."
    docker-compose down 2>/dev/null || true
    log_success "Существующие контейнеры остановлены"
}

# Функция для сборки проекта
build_project() {
    log_info "Сборка Java проекта с Maven..."

    if command -v mvn &> /dev/null; then
        mvn clean package -DskipTests
        log_success "Проект успешно собран"
    else
        log_warning "Maven не найден локально. Сборка будет выполнена внутри Docker контейнеров"
    fi
}

# Функция для запуска инфраструктуры
start_infrastructure() {
    log_info "Запуск инфраструктуры (PostgreSQL, Kafka, Zookeeper)..."

    docker-compose up -d postgres zookeeper kafka

    log_info "Ожидание готовности PostgreSQL..."
    timeout 60 bash -c 'until docker exec ledger-postgres pg_isready -U ledger_user -d ledger_db; do sleep 2; done'
    log_success "PostgreSQL готов"

    log_info "Ожидание готовности Kafka..."
    sleep 20  # Kafka требует больше времени
    log_success "Kafka готов"
}

# Функция для запуска мониторинга
start_monitoring() {
    log_info "Запуск систем мониторинга (Prometheus, Grafana)..."

    docker-compose up -d prometheus grafana kafka-ui

    log_info "Ожидание готовности Prometheus..."
    timeout 30 bash -c 'until curl -s http://localhost:9090/-/healthy > /dev/null; do sleep 2; done'
    log_success "Prometheus готов"

    log_info "Ожидание готовности Grafana..."
    timeout 30 bash -c 'until curl -s http://localhost:3000/api/health > /dev/null; do sleep 2; done'
    log_success "Grafana готов"
}

# Функция для запуска CDC
start_cdc() {
    log_info "Запуск Debezium Connect для CDC..."

    docker-compose up -d debezium

    log_info "Ожидание готовности Debezium..."
    timeout 60 bash -c 'until curl -s http://localhost:8083/ > /dev/null; do sleep 3; done'
    log_success "Debezium Connect готов"

    # Даем время на полную инициализацию
    log_info "Ожидание полной инициализации Debezium (30 секунд)..."
    sleep 30
}

# Функция для регистрации Debezium connector
register_debezium_connector() {
    log_info "Регистрация Debezium connector для ledger_journal..."

    if [ -f "debezium/ledger-connector.json" ]; then
        response=$(curl -s -X POST http://localhost:8083/connectors \
            -H "Content-Type: application/json" \
            -d @debezium/ledger-connector.json)

        if echo "$response" | grep -q '"name"'; then
            log_success "Debezium connector зарегистрирован"
        else
            # Проверяем, может коннектор уже существует
            if echo "$response" | grep -q "Connector.*already exists"; then
                log_warning "Debezium connector уже существует"
            else
                log_error "Ошибка регистрации connector: $response"
            fi
        fi
    else
        log_error "Файл debezium/ledger-connector.json не найден"
    fi

    # Проверка статуса connector
    log_info "Проверка статуса connector..."
    sleep 5
    connector_status=$(curl -s http://localhost:8083/connectors/ledger-connector/status | jq -r '.connector.state' 2>/dev/null || echo "UNKNOWN")

    if [ "$connector_status" = "RUNNING" ]; then
        log_success "Debezium connector в статусе: RUNNING"
    else
        log_warning "Debezium connector в статусе: $connector_status"
    fi
}

# Функция для запуска приложений
start_applications() {
    log_info "Запуск микросервисов..."

    # Запускаем все приложения
    docker-compose up -d payments-api ledger-service balance-projection

    # Проверяем каждое приложение
    log_info "Ожидание готовности Payments API (порт 8081)..."
    timeout 90 bash -c 'until curl -s http://localhost:8081/actuator/health | grep -q "UP"; do sleep 3; done' || log_warning "Payments API не ответил вовремя"

    log_info "Ожидание готовности Ledger Service (порт 8082)..."
    timeout 90 bash -c 'until curl -s http://localhost:8082/actuator/health | grep -q "UP"; do sleep 3; done' || log_warning "Ledger Service не ответил вовремя"

    log_info "Ожидание готовности Balance Projection (порт 8084)..."
    timeout 90 bash -c 'until curl -s http://localhost:8084/actuator/health | grep -q "UP"; do sleep 3; done' || log_warning "Balance Projection не ответил вовремя"

    log_success "Все микросервисы запущены"
}

# Функция для проверки здоровья системы
check_health() {
    log_info "Проверка здоровья всех компонентов..."
    echo ""

    # PostgreSQL
    if docker exec ledger-postgres pg_isready -U ledger_user -d ledger_db &> /dev/null; then
        log_success "PostgreSQL: UP"
    else
        log_error "PostgreSQL: DOWN"
    fi

    # Kafka
    if docker exec ledger-kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &> /dev/null; then
        log_success "Kafka: UP"
    else
        log_error "Kafka: DOWN"
    fi

    # Debezium
    if curl -s http://localhost:8083/ > /dev/null; then
        log_success "Debezium Connect: UP"
    else
        log_error "Debezium Connect: DOWN"
    fi

    # Prometheus
    if curl -s http://localhost:9090/-/healthy > /dev/null; then
        log_success "Prometheus: UP"
    else
        log_error "Prometheus: DOWN"
    fi

    # Grafana
    if curl -s http://localhost:3000/api/health > /dev/null; then
        log_success "Grafana: UP"
    else
        log_error "Grafana: DOWN"
    fi

    # Kafka UI
    if curl -s http://localhost:8080 > /dev/null; then
        log_success "Kafka UI: UP"
    else
        log_error "Kafka UI: DOWN"
    fi

    # Payments API
    if curl -s http://localhost:8081/actuator/health | grep -q "UP"; then
        log_success "Payments API: UP"
    else
        log_error "Payments API: DOWN"
    fi

    # Ledger Service
    if curl -s http://localhost:8082/actuator/health | grep -q "UP"; then
        log_success "Ledger Service: UP"
    else
        log_error "Ledger Service: DOWN"
    fi

    # Balance Projection
    if curl -s http://localhost:8084/actuator/health | grep -q "UP"; then
        log_success "Balance Projection: UP"
    else
        log_error "Balance Projection: DOWN"
    fi

    echo ""
}

# Функция для вывода информации о доступе
print_access_info() {
    echo ""
    echo "========================================================================"
    log_success "Платформа успешно запущена!"
    echo "========================================================================"
    echo ""
    echo "Доступ к сервисам:"
    echo ""
    echo "  API Endpoints:"
    echo "    Payments API:        http://localhost:8081"
    echo "    Ledger Service:      http://localhost:8082"
    echo "    Balance Projection:  http://localhost:8084"
    echo ""
    echo "  Мониторинг:"
    echo "    Prometheus:          http://localhost:9090"
    echo "    Grafana:             http://localhost:3000 (admin/admin)"
    echo "    Kafka UI:            http://localhost:8080"
    echo ""
    echo "  Инфраструктура:"
    echo "    PostgreSQL:          localhost:5432 (ledger_user/ledger_pass)"
    echo "    Kafka:               localhost:29092"
    echo "    Debezium Connect:    http://localhost:8083"
    echo ""
    echo "  Health Checks:"
    echo "    Payments API:        http://localhost:8081/actuator/health"
    echo "    Ledger Service:      http://localhost:8082/actuator/health"
    echo "    Balance Projection:  http://localhost:8084/actuator/health"
    echo ""
    echo "  Metrics:"
    echo "    Payments API:        http://localhost:8081/actuator/prometheus"
    echo "    Ledger Service:      http://localhost:8082/actuator/prometheus"
    echo "    Balance Projection:  http://localhost:8084/actuator/prometheus"
    echo ""
    echo "========================================================================"
    echo ""
    echo "Тестовый запрос:"
    echo ""
    echo "curl -X POST http://localhost:8081/api/v1/payments/transfer \\"
    echo "  -H 'Content-Type: application/json' \\"
    echo "  -d '{"
    echo "    \"idempotency_key\": \"test-001\","
    echo "    \"from_account\": \"ACC001\","
    echo "    \"to_account\": \"ACC002\","
    echo "    \"amount\": 100.00,"
    echo "    \"currency\": \"USD\","
    echo "    \"description\": \"Test transfer\""
    echo "  }'"
    echo ""
    echo "========================================================================"
    echo ""
    echo "Команды управления:"
    echo "  Остановить:          docker-compose down"
    echo "  Остановить + удалить данные: docker-compose down -v"
    echo "  Перезапустить:       docker-compose restart"
    echo "  Логи:                docker-compose logs -f [service-name]"
    echo "  Статус:              docker-compose ps"
    echo ""
    echo "========================================================================"
    echo ""
}

# Функция для создания тестового запроса
test_transfer() {
    log_info "Отправка тестового перевода..."

    response=$(curl -s -X POST http://localhost:8081/api/v1/payments/transfer \
        -H "Content-Type: application/json" \
        -d '{
            "idempotency_key": "startup-test-001",
            "from_account": "TEST001",
            "to_account": "TEST002",
            "amount": 100.00,
            "currency": "USD",
            "description": "Startup test transfer"
        }')

    if echo "$response" | grep -q "transaction_id"; then
        log_success "Тестовый перевод успешно отправлен"
        echo "Ответ: $response"
    else
        log_warning "Не удалось отправить тестовый перевод: $response"
    fi
}

# Функция для отображения логов
show_logs() {
    log_info "Показываю логи всех сервисов (Ctrl+C для выхода)..."
    docker-compose logs -f
}

################################################################################
# Главная функция
################################################################################

main() {
    echo ""
    echo "========================================================================"
    echo "  Запуск платежной платформы с Ledger Journal"
    echo "  Payment Platform with SAGA + CDC + Debezium"
    echo "========================================================================"
    echo ""

    # Проверяем аргументы командной строки
    case "${1:-}" in
        --build)
            log_info "Режим: Полная пересборка"
            check_requirements
            stop_existing
            build_project
            start_infrastructure
            start_monitoring
            start_cdc
            register_debezium_connector
            start_applications
            check_health
            print_access_info
            ;;
        --no-build)
            log_info "Режим: Запуск без пересборки"
            check_requirements
            stop_existing
            start_infrastructure
            start_monitoring
            start_cdc
            register_debezium_connector
            start_applications
            check_health
            print_access_info
            ;;
        --logs)
            show_logs
            ;;
        --test)
            test_transfer
            ;;
        --health)
            check_health
            ;;
        --stop)
            log_info "Остановка всех сервисов..."
            docker-compose down
            log_success "Все сервисы остановлены"
            ;;
        --clean)
            log_warning "Остановка и удаление всех данных..."
            read -p "Вы уверены? Все данные будут удалены [y/N]: " -n 1 -r
            echo
            if [[ $REPLY =~ ^[Yy]$ ]]; then
                docker-compose down -v
                log_success "Все сервисы остановлены и данные удалены"
            else
                log_info "Отменено"
            fi
            ;;
        --help|*)
            echo "Использование: $0 [OPTION]"
            echo ""
            echo "Опции:"
            echo "  --build       Полная пересборка и запуск (рекомендуется при первом запуске)"
            echo "  --no-build    Запуск без пересборки (используйте после первой сборки)"
            echo "  --logs        Показать логи всех сервисов"
            echo "  --test        Отправить тестовый перевод"
            echo "  --health      Проверить здоровье всех компонентов"
            echo "  --stop        Остановить все сервисы"
            echo "  --clean       Остановить и удалить все данные (volumes)"
            echo "  --help        Показать эту справку"
            echo ""
            echo "Примеры:"
            echo "  $0 --build       # Первый запуск с полной сборкой"
            echo "  $0 --no-build    # Последующие запуски"
            echo "  $0 --logs        # Посмотреть логи"
            echo "  $0 --test        # Отправить тестовый запрос"
            echo ""
            ;;
    esac
}

# Запуск главной функции
main "$@"