# 🏢 ДИТ

Вопросы с собеседований в ДИТ (Data Engineering позиция).

**Стек:** Greenplum, ClickHouse, Spark, SQL

---

## 📖 Теория

### Вопрос 1: Оптимизация запросов в Greenplum. Какие были объемы данных? Сколько времени выиграли?

**Как оптимизировать:**
1. Используй EXPLAIN ANALYZE для анализа плана
2. Проверь распределение данных (есть ли skew)
3. Используй индексы на часто фильтруемых колонках
4. Переписывай CTE в подзапросы если CTE зависима
5. Используй партиционирование для больших таблиц

```sql
-- Смотреть план выполнения
EXPLAIN ANALYZE
SELECT * FROM orders WHERE date > '2024-01-01';

-- Выполняй ANALYZE для сбора статистики
ANALYZE orders;
```
### Вопрос 2: Когда была обработка данных?

### Вопрос 3: Борьба с дублями в ClickHouse. Что хранили в ClickHouse?

```sql
-- Используй ReplacingMergeTree
CREATE TABLE events (
    id UInt32,
    event String,
    version UInt32
)
ENGINE = ReplacingMergeTree(version)
ORDER BY id;

-- Или CollapsingMergeTree
CREATE TABLE events_collapsing (
    id UInt32,
    event String,
    sign Int8  -- 1 для добавления, -1 для удаления
)
ENGINE = CollapsingMergeTree(sign)
ORDER BY id;
```
### Вопрос 4: Как добиться отображения данных в near real time с помощью clickhouse? Как бороться с дублями в clickhouse?

### Вопрос 5: Какие критерии выбора?


---

## 💻 Практика

### Задача 1: Проектирование системы сбора логов

**Как спроектировать систему сбора логов с 10,000 серверов?**

**Архитектура:**

```
Серверы (10k)
    ↓
Логирующие агенты (Fluentd/Logstash/Vector)
    ↓
Message Broker (Kafka)
    ↓
Stream Processing (Spark/Flink)
    ↓
OLAP хранилище (ClickHouse)
    ↓
Визуализация (Grafana/Kibana)
```

**Примерная структура ClickHouse:**

```sql
CREATE TABLE logs (
    timestamp DateTime,
    server_id String,
    service_name String,
    log_level String,           -- INFO, WARN, ERROR
    message String,
    trace_id String,
    attributes Map(String, String)
)
ENGINE = MergeTree()
ORDER BY (timestamp, server_id, log_level)
PARTITION BY toYYYYMM(timestamp)
SETTINGS index_granularity = 8192;

-- Создать агрегирующую таблицу для быстрых запросов
CREATE TABLE logs_summary (
    timestamp DateTime,
    server_id String,
    log_level String,
    count UInt64
)
ENGINE = SummingMergeTree()
ORDER BY (timestamp, server_id, log_level);
```

**Настройка параллелизма:**
- Используй 1 partition на сервер в Kafka
- 100+ executor'ы в Spark для параллельной обработки
- Batch размер ~1GB для оптимального throughput

---

### Задача 2: Индексы в базах данных

**Что такое индексы?**

Индекс - это структура данных которая:
- Ускоряет поиск данных O(log n) вместо O(n)
- Замедляет INSERT/UPDATE/DELETE (нужно обновлять индекс)
- Требует дополнительное дисковое пространство

**Типы индексов:**

```sql
-- B-Tree (по умолчанию)
CREATE INDEX idx_user_id ON orders (user_id);

-- Hash (для точного совпадения)
CREATE INDEX idx_hash ON orders USING HASH (order_id);

-- Bitmap (для множественных значений)
CREATE INDEX idx_bitmap ON orders (status);

-- Выражения в индексе
CREATE INDEX idx_year ON orders (EXTRACT(YEAR FROM order_date));

-- Составной индекс
CREATE INDEX idx_composite ON orders (user_id, order_date DESC);
```

**Когда использовать индексы:**
- На колонках в WHERE условии
- На колонках в JOIN условии
- На колонках в ORDER BY (для сортировки)
- НЕ на колонках которые часто обновляются
- НЕ больше 5 индексов на таблицу

---

### Задача 3: Способы избавления от дублей на SQL

```sql
-- Способ 1: ROW_NUMBER с DELETE
DELETE FROM orders
WHERE order_id NOT IN (
    SELECT MIN(order_id)
    FROM orders
    GROUP BY customer_id, order_date
);

-- Способ 2: DISTINCT
SELECT DISTINCT * FROM orders;

-- Способ 3: GROUP BY
SELECT * FROM orders GROUP BY customer_id, order_date;

-- Способ 4: Создать новую таблицу
CREATE TABLE orders_clean AS
SELECT DISTINCT * FROM orders
WHERE order_id IN (
    SELECT MIN(order_id)
    FROM orders
    GROUP BY customer_id, order_date
);

-- Способ 5: Window function
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY customer_id, order_date ORDER BY order_id) as rn
    FROM orders
)
SELECT * FROM ranked WHERE rn = 1;
```

---

### Задача 4: Борьба с перекосом данных в greenplum и spark

**Перекос данных (Data Skew) - это когда одни узлы получают намного больше данных чем другие.**

**Признаки:**
- Один executor работает намного дольше чем остальные
- Меньше памяти на одном узле быстро кончается
- Неравномерное распределение данных по партициям

**В Greenplum:**

```sql
-- Проверить распределение
SELECT gp_segment_id, COUNT(*) as cnt
FROM orders
GROUP BY gp_segment_id
ORDER BY cnt DESC;

-- Перераспределить по новому ключу
CREATE TABLE orders_new (
    order_id INT,
    customer_id INT,
    amount DECIMAL
)
DISTRIBUTED BY (customer_id);  -- Лучший ключ

-- Если все ключи скошены - используй random distribution
CREATE TABLE temp (id INT)
DISTRIBUTED RANDOMLY;
```

**В Spark:**

```python
# Использовать repartition
df_balanced = df.repartition(200, col("customer_id"))

# Если ключ сам по себе скошен - добавить salt
from pyspark.sql.functions import rand, col, concat
df_salted = df.withColumn(
    "salt", 
    (rand() * 100).cast("int")
).repartition(200, col("customer_id"), col("salt"))

# Удалить salt после join если нужно
```

---

### Задача 5: DELETE vs TRUNCATE. Как зачистить данные с диска при delete?

```sql
-- DELETE
DELETE FROM orders WHERE year(order_date) < 2020;

-- Плюсы:
-- - Можно использовать WHERE
-- - Можно откатить (ROLLBACK)
-- - Сохраняет индексы

-- Минусы:
-- - Медленнее
-- - Занимает место в логе транзакций

---

-- TRUNCATE
TRUNCATE TABLE orders;

-- Плюсы:
-- - Очень быстро
-- - Минимум логирования
-- - Освобождает место сразу

-- Минусы:
-- - Нет WHERE
-- - В некоторых БД нельзя откатить
-- - Удаляет ВСЕ данные
```

**Как зачистить место на диске:**

```sql
-- PostgreSQL/Greenplum
VACUUM FULL orders;           -- Полная чистка
VACUUM ANALYZE orders;        -- Чистка + анализ

-- Or
ALTER TABLE orders SET (fillfactor=70);
CLUSTER orders USING idx_orders;
```

---

### Задача 6: Физические типы JOIN. В каком случае будем использовать каждый из них?

```sql
-- 1. Hash Join (рекомендуется для больших таблиц)
--    Строит хеш-таблицу меньшей таблицы
--    Проходит по большей и ищет в хеше
SELECT o.*, c.*
FROM orders o
JOIN customers c ON o.customer_id = c.id;
-- EXPLAIN: -> Hash Join

-- 2. Sort Merge Join (когда таблицы отсортированы)
--    Сортирует обе таблицы
--    Проходит по обеим одновременно
-- EXPLAIN: -> Merge Join

-- 3. Nested Loop Join (когда одна таблица очень мала)
--    Для каждой строки внешней проходит по внутренней
--    O(n * m) - медленно для больших таблиц
-- EXPLAIN: -> Nested Loop Join
```

---

[← Вернуться в README](../README.md)
