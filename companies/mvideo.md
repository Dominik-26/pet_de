[← На главную](../README.md)

# 📺 М.ВИДЕО

Вопросы с собеседований в М.ВИДЕО (Data Engineer позиция).

**Стек:** Kafka, Greenplum, ClickHouse, ETL

---

## 💁‍♂️ Профессиональный опыт

### Вопрос 1: Кем видите себя через 3-4 года?

### Вопрос 2: Есть ли у вас опыт наставничества? Какую роль вы играли?

### Вопрос 3: Как вы оцениваете себя? Через сколько времени вы сможете приносить пользу?

### Вопрос 4: Какой практический опыт у вас на Python? Какие библиотеки использовали?

### Вопрос 5: Как вы настраивали интеграцию с Kafka? 

### Вопрос 6: Какие коннекторы использовали для связи в Greenplum и из него в ClickHouse? Какая технология использовалась?

### Вопрос 7: Как оптимизировал SQL запросы?

### Вопрос 8: Какие движки использовались в ClickHouse? Использовались ли Log или Kafka как движок?


---

## 📖 Теория

### Вопрос 1: Отличие ClickHouse от Greenplum

**Ответ:**

| Критерий | ClickHouse | Greenplum |
|----------|-----------|----------|
| **Тип** | OLAP (аналитика) | OLAP/OLTP гибрид |
| **Хранение** | Колоночное (MergeTree) | Колоночное (при настройке) |
| **Обновления** | Неэффективны | Более гибкие |
| **Скорость** | Очень быстро (100x) | Быстро |
| **Масштабируемость** | Горизонтальная | Горизонтальная |
| **Архитектура** | Микросервисная | Монолит с сегментами |
| **Компрессия** | Встроена (~10x) | Дополнительная |

---

### Вопрос 2: Поддерживает ли Greenplum колоночное хранение?

**Ответ:**

Да, Greenplum поддерживает колоночное хранение:

```sql
-- Создать колоночную таблицу
CREATE TABLE events (
    id INT,
    event_type VARCHAR,
    amount DECIMAL
)
WITH (APPENDONLY=true, ORIENTATION=column);

-- Или через Parquet формат
CREATE EXTERNAL TABLE ext_events (
    id int,
    event_type varchar
)
FORMAT 'PARQUET'
LOCATION 'pxf://s3/data/events/';
```

---

### Вопрос 4: Какие функции доступны в Greenplum?

**Ответ:**

**Встроенные функции:**
- **Агрегирующие:** SUM, AVG, COUNT, MIN, MAX
- **Строковые:** UPPER, LOWER, SUBSTRING, CONCAT
- **Математические:** ROUND, FLOOR, CEIL, ABS
- **Дата-время:** NOW, DATE_TRUNC, EXTRACT
- **Оконные:** ROW_NUMBER, RANK, LAG, LEAD
- **Пользовательские UDF** — на Python, SQL, C

```sql
-- Пользовательская функция
CREATE FUNCTION add_numbers(a INT, b INT) 
RETURNS INT AS $$
    SELECT a + b;
$$ LANGUAGE SQL;
```

---

### Вопрос 5: Что такое ACID?

**Ответ:**

**ACID** — свойства надежности транзакций в БД:

- **Atomicity** (Атомарность) — либо выполнена вся, либо ничего (все или ничего)
- **Consistency** (Консистентность) — данные остаются корректными
- **Isolation** (Изоляция) — транзакции не влияют друг на друга
- **Durability** (Надежность) — сохраненные данные не теряются

**Greenplum:** Полностью поддерживает ACID  
**ClickHouse:** Частично поддерживает (нет полного ACID для распределенных операций)

```sql
BEGIN;
INSERT INTO accounts VALUES (1, 1000);
UPDATE accounts SET balance = 500 WHERE id = 1;
COMMIT;  -- Атомарно или откатит все
```

---

### Вопрос 6: Что такое CTE (Common Table Expression)?

**Ответ:**

CTE — временная именованная таблица для использования в запросе (WITH clause).

**Преимущества:**
- Улучшает читаемость
- Позволяет переиспользовать результаты
- Может быть рекурсивный

```sql
-- Простой CTE
WITH monthly_sales AS (
    SELECT 
        DATE_TRUNC('month', order_date) as month,
        SUM(amount) as total
    FROM orders
    GROUP BY DATE_TRUNC('month', order_date)
)
SELECT * FROM monthly_sales WHERE total > 100000;

-- Рекурсивный CTE (для иерархий)
WITH RECURSIVE hierarchy AS (
    SELECT id, parent_id, 1 as level
    FROM categories WHERE parent_id IS NULL
    
    UNION ALL
    
    SELECT c.id, c.parent_id, h.level + 1
    FROM categories c
    JOIN hierarchy h ON c.parent_id = h.id
)
SELECT * FROM hierarchy;
```

---

### Вопрос 7: Из-за чего происходит Spill в Greenplum?

**Ответ:**

**Spill** — когда данные переполняются с памяти на диск (очень медленно).

**Причины:**
- Недостаточно памяти (work_mem) для GROUP BY
- Недостаточно памяти для JOIN
- Sort требует больше памяти, чем выделено
- Агрегация на большом наборе данных

**Как избежать:**
```sql
-- Увеличить work_mem перед запросом
SET work_mem = '2GB';

-- Или оптимизировать запрос
-- Избегать большие GROUP BY
-- Использовать более эффективные алгоритмы
```

---

### Вопрос 8: Запрос с большим числом CTE потребляет Spill — как оптимизировать?

**Ответ:**

**Проблема:** Каждый CTE может создавать промежуточные результаты в памяти.

**Решение:**

```sql
-- ❌ Плохо: много CTE с большими результатами
WITH cte1 AS (SELECT * FROM huge_table1),
     cte2 AS (SELECT * FROM cte1 WHERE condition1),
     cte3 AS (SELECT * FROM cte2 JOIN huge_table2)
SELECT * FROM cte3;

-- ✅ Хорошо: Фильтровать рано, использовать VIEW
CREATE VIEW v1 AS SELECT * FROM huge_table1 WHERE condition1;
SELECT * FROM v1 JOIN huge_table2 ON ...;

-- ✅ Альтернатива: Использовать MATERIALIZED для больших CTE
WITH cte1 AS MATERIALIZED (
    SELECT * FROM huge_table1 WHERE condition1
)
SELECT * FROM cte1;
```

**Стратегия:**
1. Фильтруй как можно раньше (в WHERE)
2. Выбирай только нужные колонки
3. Разделяй сложный запрос на несколько простых
4. Используй MATERIALIZED VIEW вместо CTE

---

### Вопрос 9: В чем особенность оконных функций?

**Ответ:**

**Особенности:**
- Сохраняют все строки (не агрегируют как GROUP BY)
- Вычисляют значение для каждой строки в окне (window frame)
- Позволяют сравнивать значения внутри окна

```sql
SELECT 
    employee_id,
    salary,
    -- Среднее по отделу
    AVG(salary) OVER (PARTITION BY department) as avg_dept,
    -- Сумма нарастающим итогом
    SUM(salary) OVER (PARTITION BY department ORDER BY hire_date) as cumsum,
    -- Ранжирование
    RANK() OVER (PARTITION BY department ORDER BY salary DESC) as rank
FROM employees;
```

**Окна (OVER):**
- `PARTITION BY` — группировка (аналог GROUP BY)
- `ORDER BY` — сортировка внутри окна
- `ROWS BETWEEN` — диапазон строк

---

### Вопрос 10: Как организовать загрузку из Kafka в ClickHouse? Какие инструменты, для двух вариантов - Batch и Near Real-time?


**Ответ:**

**Batch подход (периодическая загрузка):**

```sql
-- Таблица Kafka
CREATE TABLE kafka_events (
    timestamp DateTime,
    event_type String,
    user_id UInt32,
    data String
) ENGINE = Kafka()
SETTINGS 
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'events',
    kafka_group_id = 'clickhouse_batch',
    kafka_format = 'JSONEachRow';

-- Целевая таблица
CREATE TABLE events (
    timestamp DateTime,
    event_type String,
    user_id UInt32,
    data String
) ENGINE = MergeTree()
ORDER BY (timestamp, user_id)
PARTITION BY toYYYYMMDD(timestamp);

-- Периодическая загрузка (через Cron или Airflow)
INSERT INTO events SELECT * FROM kafka_events;
```

**Near Real-time подход (Materialized View):**

```sql
-- Автоматическая подписка на Kafka
CREATE MATERIALIZED VIEW kafka_to_events TO events AS
SELECT * FROM kafka_events;
```

**Инструменты:**
- **Kafka Engine** — встроен в ClickHouse
- **Airflow** — оркестрация batch загрузок
- **Spark/Flink** — stream processing перед ClickHouse
- **Kafka Connect** — JDBC sink connector

---


[← На главную](../README.md)