# 📺 М.ВИДЕО

Вопросы с собеседований в М.ВИДЕО (Data Engineer позиция).

**Стек:** Kafka, Greenplum, ClickHouse, ETL

---

## 📖 Теория

### Вопрос 1: Интеграция с Kafka, с чем и через что? Через что забирали и куда грузили? Что случалось с этими данными?

- **Компоненты:** Kafka используется для потоковой передачи данных
- **Источники данных:** может забирать данные с различных систем
- **Маршруты:** Kafka → Stream Processing → OLAP хранилище

### Вопрос 2: Отличие ClickHouse от Greenplum. Какие коннекторы использовали для связи в greenplum и из него в click? Какая технология использовалась?

| Критерий | ClickHouse | Greenplum |
|----------|-----------|----------|
| **Тип БД** | OLAP (аналитика) | OLAP/OLTP гибрид |
| **Хранение** | Колоночное | Колоночное |
| **Обновления** | Неэффективны | Более гибкое |
| **Скорость запросов** | Очень быстро | Быстро |
| **Масштабируемость** | Горизонтальная | Горизонтальная |
| **Архитектура** | Микросервисная | Монолит с сегментами |

### Вопрос 3: Поддерживает ли Greenplum колоночное хранение?

Greenplum поддерживает колоночное хранение через:
- Парquет формат
- Внешние таблицы
- Column-oriented compression

### Вопрос 4: Функции в Greenplum

### Вопрос 5: Как производится оптимизация SQL?

```sql
-- ПЛОХОЙ запрос (полное сканирование)
SELECT * FROM large_table WHERE UPPER(name) = 'JOHN';

-- ХОРОШИЙ запрос (используется индекс)
SELECT * FROM large_table WHERE name = 'John';

-- Используй прямые значения вместо функций
-- Используй индексы для фильтрации
-- Используй LIMIT при возможности
```

### Вопрос 6: ACID в БД

- **Atomicity** - все или ничего
- **Consistency** - консистентность данных
- **Isolation** - изоляция транзакций
- **Durability** - надежность сохранения

### Вопрос 7: Что такое CTE (Common Table Expression)?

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

### Вопрос 8: Из-за чего происходит Spill в Greenplum?

Spill - переполнение памяти на диск, происходит когда:
- Недостаточно памяти для GROUP BY
- Недостаточно памяти для JOIN
- Sort требует больше памяти чем доступно

### Вопрос 9: В запросе много CTE (Common Table Expression), он начинает потреблять spill, как его можно оптимизировать?

### Вопрос 10: В чем особенность оконных функций?

### Вопрос 11: Загрузка из Kafka в ClickHouse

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
### Вопрос 12: Какие движки и для чего использовались в clickhouse? Использовались ли log или kafka как движок?

### Вопрос 13: Какой опыт работы на python, какие библиотеки использовал?

### Вопрос 14: Кем видишь себя через 3-4 года?

### Вопрос 15: Опыт наставничества? Какая роль?

### Вопрос 16: Как оцениваешь себя? Через сколько сможешь приносить пользу?

---

[← Вернуться в README](../README.md)
