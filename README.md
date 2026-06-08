# AnomalyHarbor

Платформа для сбора, прогнозирования и детектирования аномалий в телеметрии.

Стек:
- Backend: Asyncio, FastAPI, RabbitMQ, PostgreSQL
- ML: NHITS + адаптивный Z‑score
- Monitoring: Prometheus, Grafana
- Контейнеризация: Docker Compose

---

## Содержание

- [Архитектура](#архитектура)
- [Быстрый старт](#быстрый-старт)
- [Структура проекта](#структура-проекта)
- [Компоненты](#компоненты)
    - [Сбор данных (Ingestion)](#сбор-данных-ingestion)
    - [Сохранение (Worker)](#сохранение-worker)
    - [Машинное обучение (ML)](#машинное-обучение-ml)
    - [Мониторинг](#мониторинг)
- [Метрики и дашборды Grafana](#метрики-и-дашборды-grafana)
- [Конфигурация](#конфигурация)
- [CI/CD](#cicd)

---

## Архитектура
![Архитектура AnomalyHarbor](docs/Архитектура.jpg)

Основной поток данных организован следующим образом: симулятор генерирует телеметрию и отправляет её на FastAPI‑сервер (Ingestion). FastAPI публикует сообщения в RabbitMQ. 
Worker забирает их из очереди, валидирует и сохраняет в PostgreSQL.

ML Pipeline работает независимо от ingestion. Trainer переодически забирает накопленные данные, обучает модель NHITS и сохраняет её в общий том. Inference‑сервис непрерывно подгружает актуальную модель, строит прогноз на шаг вперёд и сравнивает его с реальными значениями. Остатки анализируются Z‑score – порог аномальности подстраивается под текущую волатильность данных, что позволяет детектировать выбросы без необходимости переобучать отдельный классификатор. Результаты (прогнозы и аномалии) пишутся обратно в PostgreSQL.

Мониторинг: Prometheus собирает метрики с компонентов FastAPI, Worker, RabbitMQ и Inference‑сервиса. Grafana же используется для визуализации этих самых метрик. 
Все компоненты запускаются в Docker-контейнерах через единый `docker-compose.yml`.
В дальнейшем планируется переход на k8s.


---

## Быстрый старт

### Требования

- Docker и Docker Compose
- Python 3.12 (для запуска симулятора)

### Запуск

1. Клонируйте репозиторий:
   ```bash
   git clone <repo-url>
   cd AnomalyHarbor
   ```

2. Создайте файл `.env` на основе примера:
   ```bash
   cp config/.env.example config/.env
   ```

3. Запустите всю инфраструктуру:
   ```bash
   docker-compose up -d
   ```

4. Примените миграции базы данных:
   ```bash
   docker-compose exec anomaly_harbor_server alembic upgrade head
   ```

5. Запустите симулятор
   ```bash
   python simulator/simulator.py
   ```

6. Накопите нужное количество данных (лучше минимум 1-2 часа), а затем обучите модель:
   ```bash
   docker-compose --profile trainer run ml_trainer
   ```

7. Запустите инференс-сервис (детектор аномалий):
   ```bash
   docker-compose up -d ml_inference
   ```

8. Дашборды доступны по адресам:
    - Grafana: [http://localhost:3000](http://localhost:3000)
    - Prometheus: [http://localhost:9090](http://localhost:9090)
    - RabbitMQ Management UI: [http://localhost:15672](http://localhost:15672)

---

## Компоненты

### Сбор данных (Ingestion)

**FastAPI**

- `POST /sensor/{sensor_id}/data` — приём телеметрии от симулятора.
- `GET /health/live` — проверка состояния работоспособности.
- `GET /health/ready` — проверка готовности (включает проверку RabbitMQ).
- `GET /metrics` — метрики Prometheus.

Данные валидируются, затем публикуются в RabbitMQ (exchange `raw_telemetry`, тип `topic`).

### Сохранение (Worker)

Потребитель RabbitMQ

- Подписан на очередь `telemetry_queue` с routing key `sensor.*`.
- Сохраняет телеметрию в таблицу `telemetry` через Unit of Work.
- Метрики: `telemetry_success_total`, `telemetry_errors_total`, `telemetry_check_duration_seconds`.

### Машинное обучение (ML)

**Trainer** (запускается через профиль `trainer`)

- Загружает последние 4 часа данных из `telemetry`.
- Обучает модель NHITS (NeuralForecast) для прогнозирования.
- Сохраняет модель в том `models_data`.

**Inference**

- Загружает последнюю сохранённую модель.
- Каждые 10 секунд получает свежие данные, делает прогноз.
- Адаптивный Z‑score: по кольцевому буферу остатков определяет аномалии.
- Сохраняет прогнозы в `predictions`, аномалии — в `anomalies`.
- Метрики: `inference_cycles_total`, `anomalies_detected_total`, `predictions_total`, `inference_duration_seconds`.

### Мониторинг

- **Prometheus** (`:9090`) — сбор метрик со всех сервисов.
- **Grafana** (`:3000`, admin/admin) — визуализация.
- **RabbitMQ** — встроенный плагин `rabbitmq_prometheus` (порт `15692`).

---

## Метрики и дашборды Grafana

### Дашборд Worker

Содержит панели:

- `telemetry_success_total` — успешные сообщения
- `telemetry_errors_total` — ошибки обработки
- `histogram_quantile(0.95, rate(telemetry_check_duration_seconds_bucket[1m]))` — p95 времени обработки
- `rate(telemetry_check_duration_seconds_sum[1m]) / rate(telemetry_check_duration_seconds_count[1m])` — среднее время
  обработки

### Дашборд ML Inference

- `anomalies_detected_total` — количество обнаруженных аномалий
- `predictions_total` — количество прогнозов
- `inference_cycles_total` — циклы инференса
- `rate(inference_errors_total[1m])` — ошибки инференса в минуту
- `histogram_quantile(0.95, rate(inference_duration_seconds_bucket[1m]))` — p95 времени цикла

---

## Конфигурация

Все переменные окружения задаются в `config/.env`. Шаблон: `config/.env.example`.

```ini
BASE_URL = http://localhost:8000
RABBITMQ_URL = amqp://rabbit:rabbit@rabbitmq
EXCHANGE_NAME = raw_telemetry
SENSORS_IDS = ["sensor_1","sensor_2","sensor_3"]
POSTGRES_DSN = postgresql+asyncpg://postgres:postgres@postgres/telemetry_db
QUEUE_NAME = telemetry_queue
SIMULATOR_INTERVAL_SECONDS = 5
```

---

## CI/CD

Линтинг и форматирование выполняются через GitHub Actions (`.github/workflows/lint.yaml`).

Локально можно использовать pre-commit:

```bash
pre-commit install
pre-commit run --all-files
```
