# ДЗ-1. ETL: Kafka → Postgres

1000 заказов пишутся в Kafka и загружаются в Postgres.

PS: Сделано совместно с Cursor)

## Источник

Kafka, топик `orders`, одна партиция. Брокер: `localhost:9092`. Сообщения генерирует `scripts/produce_orders.py`.

В топике заказы: кто купил, когда, на какую сумму и в каком статусе. Сообщений 1000.

Kafka взята как источник-поток: отдельный скрипт пишет события, ноутбук их читает.

## Схема источника

Одно сообщение — JSON.

| Поле | Тип |
| :--- | :--- |
| `order_id` | string (UUID), ключ сообщения |
| `order_date` | string, ISO-8601 UTC |
| `user_id` | int, от 1 до 100 |
| `amount` | number, два знака после запятой |
| `status` | string: `new`, `processing`, `delivered`, `cancelled` |

```json
{"order_id": "68eb1d75-1609-5eea-9204-ae20b33982bd", "order_date": "2026-10-01T00:00:00+00:00", "user_id": 4, "amount": 7418.09, "status": "processing"}
```

## Схема целевой таблицы

Postgres 15, база `raw_data`, таблица `stg.orders`. Создаётся в `init/init.sql` при первом запуске. `order_id` уникальный, повторная загрузка не создаёт дубли.

| Поле | Тип |
| :--- | :--- |
| `id` | `SERIAL PRIMARY KEY` |
| `order_id` | `UUID UNIQUE NOT NULL` |
| `order_date` | `TIMESTAMP NOT NULL` |
| `user_id` | `INT NOT NULL` |
| `amount` | `NUMERIC(10, 2) NOT NULL` |
| `status` | `VARCHAR(50) NOT NULL` |
| `loaded_at` | `TIMESTAMP DEFAULT now()` |

Подключение с хоста: `localhost:5432`, логин и пароль в `.env`.

## Архитектура

`produce_orders.py` → топик `orders` → `notebooks/etl.ipynb` → `stg.orders`.

```mermaid
flowchart LR
    producer["produce_orders.py"] --> kafka["Kafka orders"]
    kafka --> etl["etl.ipynb"]
    etl --> pg["stg.orders"]
```

## Как запустить

Нужны Docker и Python 3.10+. Команды из корня репозитория.

```bash
git clone <url-репозитория> hw-1
cd hw-1
cp .env.example .env

docker compose up -d
docker compose wait kafka-init
docker compose ps
```

`postgres` и `kafka` должны быть `Up (healthy)`. `kafka-init` завершается с кодом 0: он только создаёт топик.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/produce_orders.py
```

Ожидается `Produced 1000 orders to topic orders, partitions=[0]`.

```bash
jupyter nbconvert --to notebook --execute --inplace notebooks/etl.ipynb
docker exec hw1_postgres psql -U de_user -d raw_data -c "SELECT COUNT(*) FROM stg.orders;"
```

Ожидается `1000`. Повторный запуск ноутбука вставляет 0 строк.

## Результат

Ячейка «Проверка» после первого прогона:

```text
SELECT COUNT(*) = 1000

   id                              order_id          order_date  user_id   amount      status
0   1  68eb1d75-1609-5eea-9204-ae20b33982bd 2026-10-01 00:00:00        4  7418.09  processing
1   2  430afe98-a0f2-5625-9189-88a1127b427f 2026-10-01 00:15:00       29  1403.98         new
2   3  07872566-0d04-569f-b726-59faf15fabc2 2026-10-01 00:30:00       87  7409.27         new
3   4  fb135e1d-6cb2-5ee3-ab35-c52d4ac50083 2026-10-01 00:45:00       76  4225.00         new
4   5  4a9c6239-7d90-5b2b-9dde-11117551f65e 2026-10-01 01:00:00       12  2194.19         new
```

## Что можно улучшить

Продюсер при повторном запуске дописывает те же 1000 заказов в топик. Ноутбук каждый раз читает топик с начала. Для постоянного потока лучше запоминать смещение и не писать один и тот же батч заново.
