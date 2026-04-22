# Async Payment Processing Service

Микросервис для асинхронной обработки платежей. Принимает HTTP-запросы на оплату,
кладёт событие в RabbitMQ через **Outbox pattern**, обрабатывает платёж в отдельном
consumer'е, шлёт webhook-уведомление с повторными попытками и пишет не обработанные
сообщения в таблицу Dead Letter.

## Стек

- Python 3.12 + `uv`
- FastAPI + Pydantic v2
- SQLAlchemy 2.0 (async) + Alembic
- PostgreSQL 16
- RabbitMQ 3.13 + FastStream
- Docker + docker-compose

## Архитектура

```
┌────────┐   POST /payments            ┌───────────┐
│ Клиент │ ──────────────────────────► │  FastAPI  │
└────────┘                             └─────┬─────┘
                                             │ tx: INSERT payment + INSERT outbox
                                             ▼
                                       ┌───────────┐
                                       │ Postgres  │
                                       └─────┬─────┘
                                             │ SELECT ... FOR UPDATE SKIP LOCKED
                                             ▼
                                ┌─────────────────────────┐
                                │  Outbox Publisher       │
                                │  (отдельный воркер)     │
                                └────────────┬────────────┘
                                             │ publish payment.created
                                             ▼
                                       ┌───────────┐
                                       │ RabbitMQ  │
                                       │ payments  │──► payments.new
                                       └─────┬─────┘
                                             │
                                             ▼
                                ┌─────────────────────────┐
                                │  Consumer               │
                                │  • эмуляция 2-5с        │
                                │    (90% success)        │
                                │  • UPDATE payment       │
                                │  • webhook + retry 3x   │
                                │  • Dead Letter table    │
                                └────────────┬────────────┘
                                             │
                                             ▼
                                         webhook_url
```

Сервисы запускаются как три независимых процесса: `api`, `outbox_publisher`, `consumer`.

## Компоненты

- **Outbox pattern** — при создании платежа запись в `payments` и событие в `outbox`
  пишутся в одной транзакции. Отдельный воркер `outbox_publisher` опрашивает таблицу
  раз в секунду (`FOR UPDATE SKIP LOCKED` — поддерживает горизонтальное масштабирование)
  и публикует события в RabbitMQ, выставляя `published_at`.
- **Idempotency** — обязательный заголовок `Idempotency-Key`. В БД на поле стоит
  `UNIQUE`. Повторный запрос с тем же ключом возвращает существующий платёж (200).
  Race-condition при одновременных запросах покрыт через обработку `IntegrityError`.
- **Retry** — webhook повторяется до 3 раз с экспоненциальной задержкой
  (`2s → 4s → 8s`). Параметры конфигурируются.
- **Dead Letter** — если webhook не удалось доставить после всех попыток или
  возникла необработанная ошибка, сообщение сохраняется в таблицу
  `dead_letter_messages` с текстом ошибки и числом попыток.
- **Auth** — статический API-ключ в заголовке `X-API-Key` на всех бизнес-эндпоинтах.

## Структура проекта

```
.
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── alembic.ini
├── migrations/
├── scripts/
│   ├── api_entrypoint.sh
│   ├── consumer_entrypoint.sh
│   └── outbox_entrypoint.sh
└── src/
    └── app/
        ├── api/              # FastAPI приложение + роуты
        ├── broker/           # RabbitMQ topology (exchange, queues)
        ├── db/               # SQLAlchemy модели и сессии
        ├── schemas/          # Pydantic DTO
        ├── services/         # Бизнес-логика
        ├── workers/
        │   ├── outbox_publisher.py
        │   └── processor.py  # Consumer
        ├── config.py
        └── logging_config.py
```

## Запуск

```bash
cp .env.example .env
docker compose up --build
```

Миграции накатываются автоматически при старте контейнера `api`.

Сервисы:

- API:       http://localhost:8000 (Swagger: http://localhost:8000/docs)
- RabbitMQ:  http://localhost:15672 (guest / guest)
- Postgres:  localhost:5432 (payments / payments)

## API

Во всех запросах к `/api/v1/*` требуется заголовок `X-API-Key`.

### Создание платежа

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: supersecretkey" \
  -H "Idempotency-Key: order-12345" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "199.99",
    "currency": "RUB",
    "description": "Подписка Pro, 1 месяц",
    "metadata": {"order_id": "12345", "user_id": 42},
    "webhook_url": "https://example.com/webhook/payments"
  }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "c6a4a8c6-52a0-4e5d-9a72-8d20e9b8a7f1",
  "status": "pending",
  "created_at": "2026-04-21T12:34:56.789+00:00"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт `200 OK` и тот же `payment_id`
без создания дубля.

### Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/c6a4a8c6-52a0-4e5d-9a72-8d20e9b8a7f1 \
  -H "X-API-Key: supersecretkey"
```

```json
{
  "id": "c6a4a8c6-52a0-4e5d-9a72-8d20e9b8a7f1",
  "idempotency_key": "order-12345",
  "amount": "199.9900",
  "currency": "RUB",
  "description": "Подписка Pro, 1 месяц",
  "metadata": {"order_id": "12345", "user_id": 42},
  "status": "succeeded",
  "webhook_url": "https://example.com/webhook/payments",
  "created_at": "2026-04-21T12:34:56.789+00:00",
  "processed_at": "2026-04-21T12:35:00.123+00:00"
}
```

### Webhook payload

Consumer делает `POST` на `webhook_url` следующим телом:

```json
{
  "payment_id": "c6a4a8c6-52a0-4e5d-9a72-8d20e9b8a7f1",
  "status": "succeeded",
  "amount": "199.9900",
  "currency": "RUB",
  "description": "Подписка Pro, 1 месяц",
  "metadata": {"order_id": "12345", "user_id": 42},
  "processed_at": "2026-04-21T12:35:00.123+00:00"
}
```

Webhook считается доставленным при HTTP 2xx. При 3xx+/ошибке сети делаются ретраи.

## Проверка Dead Letter

Для теста DLQ укажите заведомо неработающий `webhook_url`:

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: supersecretkey" \
  -H "Idempotency-Key: dlq-test-1" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "10.00",
    "currency": "USD",
    "webhook_url": "http://localhost:1/does-not-exist"
  }'
```

Через ~16 секунд (2 + 4 + 8 секунд ретраев) запись появится в таблице:

```sql
SELECT * FROM dead_letter_messages ORDER BY created_at DESC LIMIT 5;
```

## Переменные окружения

См. `.env.example`. Ключевые:

| Переменная                        | Значение по умолчанию | Описание                              |
| --------------------------------- | --------------------- | ------------------------------------- |
| `API_KEY`                         | `supersecretkey`      | Ключ для `X-API-Key`                  |
| `PROCESSING_MIN_SECONDS`          | `2`                   | Минимальная задержка эмуляции         |
| `PROCESSING_MAX_SECONDS`          | `5`                   | Максимальная задержка эмуляции        |
| `PROCESSING_SUCCESS_RATE`         | `0.9`                 | Доля успешных платежей                |
| `WEBHOOK_MAX_ATTEMPTS`            | `3`                   | Макс. попыток доставки webhook        |
| `WEBHOOK_INITIAL_BACKOFF_SECONDS` | `2`                   | Стартовая задержка (удваивается)      |
| `WEBHOOK_TIMEOUT_SECONDS`         | `10`                  | Таймаут HTTP-запроса                  |
| `OUTBOX_POLL_INTERVAL_SECONDS`    | `1.0`                 | Период опроса outbox                  |
| `OUTBOX_BATCH_SIZE`               | `100`                 | Размер батча при публикации           |

## Локальный запуск без Docker

```bash
uv sync
export $(cat .env | xargs)
alembic upgrade head
uvicorn app.api.main:app --reload --app-dir src
# в отдельных терминалах:
python -m app.workers.outbox_publisher
python -m app.workers.processor
```
