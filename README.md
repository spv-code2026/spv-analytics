# 📊 SPV_Analytics

Система аналитики и мониторинга данных (дашборд для отслеживания лидов и сделок).

## 🛠 Технологический стек
* **Backend:** Python, FastAPI
* **База данных:** MySQL (SQLAlchemy, PyMySQL)
* **Frontend:** HTML, Jinja2
* **Инфраструктура:** Docker, Docker Compose

## 🚀 Быстрый запуск (через Docker)
1. Клонируйте репозиторий:
   git clone https://github.com/spv-code2026/spv-analytics.git
2. Создайте файл .env в корне проекта.
3. Запустите контейнеры:
   docker compose up -d --build

## 💻 Локальный запуск
1. Создайте и активируйте виртуальное окружение:
   python3 -m venv venv
   source venv/bin/activate
2. Установите зависимости:
   pip install -r requirements.txt
3. Запустите сервер:
   uvicorn app.main:app --host 0.0.0.0 --port 8080 --reload

## 🔐 Переменные окружения (.env)
DB_HOST=localhost
DB_PORT=3306
DB_USER=root
DB_PASSWORD=your_password
DB_NAME=ma_analytics
