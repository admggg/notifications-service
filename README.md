# Notification Service (микросервис уведомлений)

Микросервис для системы оповещений интернет-магазина. Принимает события заказов,
сохраняет их в PostgreSQL и гарантированно доставляет уведомления через RabbitMQ
(персистентные сообщения, ручное подтверждение, Dead Letter Queue, повторы).

## Стек

- **Go** (стандартный `net/http`)
- **PostgreSQL** — хранение событий (драйвер `pgx` / `pgxpool`)
- **RabbitMQ** — брокер сообщений (`amqp091-go`)
- **Валидация** — `go-playground/validator`
- **Документация** — Swagger (`swaggo`)
- Инфраструктура поднимается через **docker-compose**

## Требования

- Go 1.22+
- Docker и Docker Compose

## Быстрый старт

```bash
# 1. Подготовить переменные окружения (креды PostgreSQL и RabbitMQ)
cp .env.example .env

# 2. Поднять инфраструктуру (PostgreSQL + RabbitMQ)
docker compose up -d

# 3. Запустить сервис
go run ./cmd/notifier
```

Креды контейнеров вынесены в `.env` (в git не коммитится). Шаблон — `.env.example`;
Docker Compose автоматически подставляет эти переменные в `docker-compose.yml`.

Сервис слушает `http://localhost:8080`.
Веб-панель RabbitMQ: `http://localhost:15672` (логин/пароль `guest` / `guest`).

При старте сервис:
- подключается к PostgreSQL (с таймаутом);
- подключается к RabbitMQ с повторами (экспоненциальная задержка);
- объявляет топологию очередей;
- запускает consumer, планировщик (каждые 30 с) и HTTP-сервер.

## Переменные окружения

| Переменная      | Значение по умолчанию                                   | Описание                      |
|-----------------|--------------------------------------------------------|-------------------------------|
| `DATABASE_URL`  | `postgres://postgres:postgres@localhost:5432/notifier` | строка подключения к Postgres |
| `RABBITMQ_URL`  | `amqp://guest:guest@localhost:5672/`                   | строка подключения к RabbitMQ |
| `HTTP_ADDR`     | `:8080`                                                | адрес HTTP-сервера            |

Значения по умолчанию совпадают с `docker-compose.yml`, поэтому локально ничего
настраивать не нужно.

## API

Базовый префикс: `/api`. Каждый запрос логируется с `correlation_id`
(заголовок `X-Correlation-ID` — принимается от клиента или генерируется).

### `POST /api/events` — создать событие

Тело запроса:
```json
{
  "user_id": "u1",
  "order_id": "o1",
  "event_type": "created",
  "payload": { "sum": 100 }
}
```
- `user_id`, `order_id` — обязательны;
- `event_type` — только `created` | `paid` | `shipped`.

Ответ `201`:
```json
{ "event_id": "uuid", "status": "queued" }
```

Пример:
```bash
curl -X POST http://localhost:8080/api/events \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u1","order_id":"o1","event_type":"created","payload":{"sum":100}}'
```

### `GET /api/events` — список событий пользователя

Query-параметры:
- `user_id` (обязателен);
- `event_type`, `status` — опциональные фильтры;
- `page` (по умолчанию 1), `limit` (по умолчанию 20, максимум 100).

```bash
curl "http://localhost:8080/api/events?user_id=u1&status=pending&page=1&limit=20"
```

### `GET /api/events/{event_id}` — детали события

Требует query-параметр `user_id`. Возвращает все поля события, включая `payload`
и `error_message` (если статус `failed`). Возвращает `404`, если событие не найдено
или принадлежит другому пользователю.

```bash
curl "http://localhost:8080/api/events/<event_id>?user_id=u1"
```

### `POST /api/admin/retry-pending` — ручной триггер

Принудительно публикует `pending`-события вне расписания (для отладки).
```bash
curl -X POST http://localhost:8080/api/admin/retry-pending
```

## Формат ошибок

```json
{
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "ошибка валидации полей",
    "fields": { "UserID": "required" }
  }
}
```

## Архитектура

Разделение на слои (зависимости направлены вниз):

```
HTTP (net/http) -> Handler -> Service -> Repository -> PostgreSQL
                                |
                                +------> Publisher (интерфейс) -> RabbitMQ
```

- **handler** — разбор HTTP-запросов, валидация формата, формат ответов/ошибок;
- **service** — бизнес-логика, валидация полей, генерация `event_id`;
- **repository** — доступ к PostgreSQL через `pgx`;
- **broker** — публикация и потребление сообщений RabbitMQ (за интерфейсами);
- **scheduler** — периодическая публикация `pending`-событий;
- **middleware** — `correlation_id` и логирование запросов.

## Обработка событий (конвейер)

1. Событие создаётся со статусом `pending`.
2. Планировщик раз в 30 с (или ручной `retry-pending`) забирает `pending`
   пачкой до 10 штук и публикует в `orders.exchange` (персистентно, `DeliveryMode: 2`).
3. Consumer слушает `notifications.queue`, имитирует отправку (`100ms`):
   - **успех** -> статус `sent`, `Ack` (после обновления БД);
   - **сбой** (симуляция 10%) -> `Nack(requeue=false)` -> сообщение уходит в DLQ,
     счётчик попыток увеличивается;
   - после **3 неудач** событие помечается `failed`.

## Топология RabbitMQ

| Объект                  | Назначение                                      |
|-------------------------|-------------------------------------------------|
| `orders.exchange`       | основной exchange (direct)                      |
| `notifications.queue`   | основная очередь (`x-dead-letter-exchange`)     |
| `notifications.dlx`     | dead-letter exchange                            |
| `notifications.dlq`     | очередь для сбойных сообщений                    |

## Swagger

Аннотации описаны в комментариях над обработчиками. Генерация спецификации:

```bash
# установить утилиту (один раз)
go install github.com/swaggo/swag/cmd/swag@latest

# сгенерировать docs/
swag init -g cmd/notifier/main.go
```

После генерации Swagger UI доступен по адресу `http://localhost:8080/swagger/index.html`.

## Схема БД

Миграция `migrations/0001_create_events.sql` применяется автоматически при первом
старте контейнера PostgreSQL (через `/docker-entrypoint-initdb.d`).
