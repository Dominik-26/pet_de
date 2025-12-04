# 📺 М.ВИДЕО

Вопросы с собеседований в М.ВИДЕО (Data Engineer позиция).

**Стек:** Kafka, Greenplum, ClickHouse, ETL

---

## 📖 Теория

### Вопрос 1: Интеграция с Kafka

- **Компоненты:** Kafka используется для потоковой передачи данных
- **Источники данных:** может забирать данные с различных систем
- **Маршруты:** Kafka → Stream Processing → OLAP хранилище

### Вопрос 2: Отличие ClickHouse от Greenplum

| Критерий | ClickHouse | Greenplum |
|----------|-----------|----------|
| **Тип БД** | OLAP (аналитика) | OLAP/OLTP гибрид |
| **Хранение** | Колоночное | Колоночное |
| **Обновления** | Неэффективны | Более гибкое |
| **Скорость запросов** | Очень быстро | Быстро |
| **Масштабируемость** | Горизонтальная | Горизонтальная |
| **Архитектура** | Микросервисная | Монолит с сегментами |

### Вопрос 3: Greenplum - колоночное хранение

Greenplum поддерживает колоночное хранение через:
- Парquет формат
- Внешние таблицы
- Column-oriented compression

### Вопрос 4: ACID в БД

- **Atomicity** - все или ничего
- **Consistency** - консистентность данных
- **Isolation** - изоляция транзакций
- **Durability** - надежность сохранения

### Вопрос 5: CTE (Common Table Expression)

```sql
WITH sales_by_month AS (
    SELECT 
        DATE_TRUNC('month', order_date) as month,
        SUM(amount) as total
    FROM orders
    GROUP BY DATE_TRUNC('month', order_date)
)
SELECT * FROM sales_by_month WHERE total > 100000;
```

### Вопрос 6: Spill в Greenplum

Spill - переполнение памяти на диск, происходит когда:
- Недостаточно памяти для GROUP BY
- Недостаточно памяти для JOIN
- Sort требует больше памяти чем доступно

---

## 💻 Практика

### Задача 1: Загрузка из Kafka в ClickHouse

**Batch подход:**

```sql
-- Создать таблицу Kafka в ClickHouse
CREATE TABLE kafka_events (
    timestamp DateTime,
    event_type String,
    user_id UInt32,
    data String
) ENGINE = Kafka()
SETTINGS kafka_broker_list = 'localhost:9092',
          kafka_topic_list = 'events',
          kafka_group_id = 'clickhouse_group',
          kafka_format = 'JSONEachRow';

-- Создать целевую таблицу
CREATE TABLE events (
    timestamp DateTime,
    event_type String,
    user_id UInt32,
    data String
) ENGINE = MergeTree()
ORDER BY (timestamp, user_id);

-- Загрузить данные (batch)
INSERT INTO events
SELECT * FROM kafka_events;
```

**Near Real-time подход (Materialized View):**

```sql
CREATE MATERIALIZED VIEW kafka_to_events TO events AS
SELECT * FROM kafka_events;
```

---

### Задача 2: Оптимизация SQL запросов

```sql
-- ПЛОХОЙ запрос (полное сканирование)
SELECT * FROM large_table WHERE UPPER(name) = 'JOHN';

-- ХОРОШИЙ запрос (используется индекс)
SELECT * FROM large_table WHERE name = 'John';

-- Используй прямые значения вместо функций
-- Используй индексы для фильтрации
-- Используй LIMIT при возможности
```

---

[← Вернуться в README](../README.md)
