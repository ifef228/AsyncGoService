#!/bin/bash

# Скрипт для запуска асинхронного Go сервиса

echo "🚀 Запуск AsyncGoService..."
echo ""

# Цвета для вывода
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Проверяем Go
if ! command -v go &> /dev/null; then
    echo -e "${RED}❌ Go не установлен!${NC}"
    echo "Установите Go: https://golang.org/dl/"
    exit 1
fi

# Переходим в директорию сервиса
cd "$(dirname "$0")"

# Устанавливаем зависимости
echo -e "${YELLOW}📦 Установка зависимостей Go...${NC}"
go mod download
echo ""

# Настройка переменных окружения (можно изменить)
export MAIN_SERVICE_URL="${MAIN_SERVICE_URL:-http://localhost:8080}"
export ASYNC_TOKEN="${ASYNC_TOKEN:-async123}"

echo -e "${GREEN}⚙️  Конфигурация:${NC}"
echo "   MAIN_SERVICE_URL: $MAIN_SERVICE_URL"
echo "   ASYNC_TOKEN: $ASYNC_TOKEN"
echo ""

# Функция для очистки при выходе
cleanup() {
    echo ""
    echo -e "${YELLOW}🛑 Остановка AsyncGoService...${NC}"
    if [ ! -z "$SERVICE_PID" ]; then
        kill $SERVICE_PID 2>/dev/null || true
    fi
    echo -e "${GREEN}✅ Сервис остановлен${NC}"
    exit 0
}

trap cleanup SIGINT SIGTERM

# Запускаем сервис
echo -e "${GREEN}🔧 Запуск AsyncGoService на порту 8082...${NC}"
go run main.go > async-service.log 2>&1 &
SERVICE_PID=$!

# Ждем, пока сервис запустится
echo -e "${YELLOW}⏳ Ожидание запуска сервиса...${NC}"
for i in {1..10}; do
    if curl -s http://localhost:8082/api/health > /dev/null 2>&1; then
        echo -e "${GREEN}✅ AsyncGoService запущен!${NC}"
        break
    fi
    if [ $i -eq 10 ]; then
        echo -e "${YELLOW}⚠️  Сервис еще запускается...${NC}"
        echo "Проверьте логи: tail -f async-service.log"
        break
    fi
    sleep 1
done

echo ""
echo "═══════════════════════════════════════════════════════════"
echo -e "${GREEN}✅ ASYNC GO SERVICE ЗАПУЩЕН!${NC}"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "📡 Сервис: http://localhost:8082"
echo "🔍 Health: http://localhost:8082/api/health"
echo "📋 Tasks:  http://localhost:8082/api/tasks"
echo ""
echo "📋 Логи: tail -f async-service.log"
echo ""
echo "🛑 Для остановки нажмите Ctrl+C"
echo "═══════════════════════════════════════════════════════════"
echo ""

# Ждем завершения
wait
