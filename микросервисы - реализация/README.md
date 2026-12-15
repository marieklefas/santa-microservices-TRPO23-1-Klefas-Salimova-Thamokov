# Тайный Санта: реализация

**Выполнили:** Клефас Мария, Салимова Алиса, Тхамоков Анзор, группа ТРПО23-1.

Вторая часть работы: код системы, архитектура которой описана в [docs/](docs/README.md). Имена сервисов, полей, статусов, событий и кодов ошибок взяты из [docs/conventions.md](docs/conventions.md) без изменений.

## Стек

- Python 3.12, FastAPI — REST API сервисов;
- PostgreSQL 16 — отдельная база на каждый сервис (`group_db`, `draw_db`, `payment_db`, `order_db`, `notification_db`) в одном контейнере;
- RabbitMQ 3.13 — события (exchange `group.events`, `draw.events`, `order.events`);
- Docker Compose — запуск всей системы одной командой.

Внешние системы (платежный провайдер, маркетплейс) заменены эмуляторами, которые можно заставить отвечать ошибкой. Telegram и почта эмулируются записью в лог Notification Service.

## Запуск

Нужен запущенный Docker Desktop.

```powershell
docker compose up -d --build
```

Через 20–30 секунд все сервисы подключатся к RabbitMQ. Проверить:

```powershell
docker compose ps
```

Остановить и удалить данные:

```powershell
docker compose down -v
```

Файл `.env` с `COMPOSE_BAKE=false` нужен из-за кириллицы в пути к папке: без него `docker compose build` падает с ошибкой `x-docker-expose-session-sharedkey`.

| Что | Адрес |
|---|---|
| API Gateway (единственная точка входа) | http://localhost:8080 |
| Эмулятор маркетплейса (управление сбоями) | http://localhost:8091/docs |
| Эмулятор платежного провайдера | http://localhost:8092/docs |
| RabbitMQ (santa / santa) | http://localhost:15672 |
| PostgreSQL (santa / santa) | localhost:5433 |

## Демонстрация сценариев

Скрипт прогоняет через API Gateway сценарии из [docs/04-main-process.md](docs/04-main-process.md). Каждый раз создается новая группа, поэтому запускать можно сколько угодно раз.

```powershell
pip install httpx
```

```powershell
python scripts/demo.py success
```

| Команда | Сценарий | Что видно |
|---|---|---|
| `success` | 0. Успешный заказ | Жеребьевка кольцом, каталог в пределах бюджета, повтор с тем же `Idempotency-Key` возвращает тот же заказ, `PAID → SHIPPED → DELIVERED`, подопечный не может выйти (`GIFT_ALREADY_SHIPPED`) |
| `out-of-stock` | Сбой 1. Товар закончился после холда | Заказ `FAILED`/`OUT_OF_STOCK`, холд у провайдера `RELEASED`, второй заказ проходит |
| `crash` | Сбой 2. Order Service упал посреди саги | Сервис падает после ответа маркетплейса, Docker его перезапускает, сага продолжается с шага `PLACE_MARKETPLACE_ORDER`, на маркетплейсе один заказ |
| `leave` | Сбой 3. Участник вышел после жеребьевки | Заказ Санты вышедшего `CANCELLED`/`PARTICIPANT_LEFT`, деньги `REFUNDED`, у Санты новый подопечный |
| `all` | Все по очереди | |

Логи, в которых видно, что происходит внутри:

```powershell
docker compose logs -f order-service notification-service
```

### Ручное управление сбоями

| Что сломать | Команда |
|---|---|
| Маркетплейс недоступен | `POST http://localhost:8091/admin/mode` с телом `{"down": true}` |
| Следующий заказ на маркетплейсе отклонен | `POST http://localhost:8091/admin/fail-next-order` с телом `{"code": "OUT_OF_STOCK"}` |
| Изменить цену или остаток товара | `PUT http://localhost:8091/admin/products/p-001` с телом `{"price": 120000, "stock": 0}` |
| Отправить подарок / доставить | `POST http://localhost:8091/admin/orders/{orderId}/ship` и `.../deliver` |
| Платежный провайдер недоступен | `POST http://localhost:8092/admin/mode` с телом `{"down": true}` |
| Банк отклоняет карту | `paymentMethodToken: "tok_declined"` в `createGiftOrder` |
| Упасть любой сервис | `docker compose stop group-service` (и `start`) |
| Telegram недоступен | `CHANNELS_DOWN: TELEGRAM` у notification-service в `docker-compose.yml` |

Удобнее всего вызывать admin-методы со страниц `/docs` эмуляторов (Swagger UI).

## Аутентификация

Аутентификация вне рамок системы (глоссарий в conventions.md). В учебной версии токен — это сам `userId`: любой UUID в заголовке `Authorization: Bearer <uuid>`. Gateway проверяет, что токен есть, и передает его сервисам в `X-User-Id`.

## Структура

```
common/                      общий код всех сервисов
  broker.py                  конверт события, Transactional Outbox, идемпотентный потребитель
  db.py                      подключение к PostgreSQL, таблицы outbox и processed_events
  web.py                     формат ошибки, X-Request-Id, логирование
services/
  api-gateway/               маршрутизация, проверка токена, закрытие /internal
  group-service/             группы, участники, адреса, shipped_gifts
  draw-service/              жеребьевка и перестройка пар
  payment-service/           холд, списание, отмена холда, возврат
  order-service/main.py      API заказов, вебхуки маркетплейса, обработчики событий
  order-service/saga.py      оркестратор саги заказа подарка
  notification-service/      уведомления по событиям
emulators/
  marketplace/               каталог, заказы, вебхуки доставки
  payment-provider/          двухстадийная оплата
infra/create-databases.sql   создание баз сервисов
scripts/demo.py              демонстрация сценариев
docker-compose.yml, Dockerfile, requirements.txt
```

## Где в коде решения из документов

| Решение | Где |
|---|---|
| ADR-001. Оркестрация саги | `services/order-service/saga.py`: шаги и компенсации, состояние в таблице `saga_state`, фоновый обработчик, после перезапуска продолжает незавершенные саги |
| ADR-002. RabbitMQ | `common/broker.py`: exchange типа topic, очереди `<сервис>.<exchange>`, `.dlq`, ack после коммита |
| ADR-003. Outbox | `common/broker.py`, `add_to_outbox` и `run_outbox`: событие пишется в той же транзакции, отправка раз в секунду с подтверждением брокера |
| ADR-004. Идемпотентность | `Idempotency-Key` в `createGiftOrder` (`order_db.idempotency_keys`) и в Payment Service (`payment_db.idempotency_keys`), ключи `hold-/capture-/release-/refund-/order-{giftOrderId}`, `processed_events` у потребителей, дедупликация вебхуков по `webhookId` |
| ADR-005. Холд и списание | `services/payment-service`, частичное списание при снижении цены |
| Бизнес-правило 3 (один активный заказ) | проверка и уникальный частичный индекс `gift_orders_one_active` |
| Бизнес-правило 5 (холд 30 минут) | `HOLD_TIMEOUT_SECONDS`, компенсация `TIMEOUT` |
| Бизнес-правило 7 (повторы 1, 5, 30 с) | `RETRY_DELAYS`, `schedule_retry` в `saga.py`; время следующей попытки хранится в базе, поэтому повторы переживают перезапуск. Если не отвечает сам Payment или Group Service (а не внешняя система), сага ждет его до таймаута 30 минут, как в defense.md |
| Падение RabbitMQ | `Broker.run` в `common/broker.py`: сервисы работают без брокера, после его подъема сами переподключаются и восстанавливают подписки, события из outbox уходят |
| Бизнес-правила 8, 9 (запрет выхода) | `leave_group` в Group Service, проверка по своей копии `shipped_gifts` |
| Бизнес-правило 10 (изменение цены) | `place_marketplace_order` в `saga.py` |
| Адрес не виден Санте | адрес выдает только `/internal/...`, Gateway этот путь не пропускает; в `order_db` адрес не сохраняется |

Упрощения учебной версии: эмуляторы хранят данные в памяти (сбрасываются при перезапуске), все базы в одном контейнере PostgreSQL, таблицы создаются при старте сервиса без миграций, один экземпляр каждого сервиса.
