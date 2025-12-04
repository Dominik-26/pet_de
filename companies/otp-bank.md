# 🏦 ОТП Банк

Вопросы с собеседований в ОТП Банк (Data Engineer позиция).

**Стек:** Greenplum, SQL, Data Warehouse

---

## 📖 Теория

### Вопрос 1: Виды распределений данных в Greenplum

В Greenplum существуют разные способы распределения данных по segment'ам:

- **Hash Distribution** - данные распределяются по хеш-функции от ключа
- **Random Distribution** - равномерно по случайному распределению
- **Replicated Distribution** - копия на каждом сегменте (для служебных таблиц)

```sql
-- Hash распределение (рекомендуется)
CREATE TABLE employees (id INT, name TEXT)
DISTRIBUTED BY (id);

-- Random распределение
CREATE TABLE temp_data (value INT)
DISTRIBUTED RANDOMLY;

-- Replicated (для малых таблиц)
CREATE TABLE dim_date
DISTRIBUTED REPLICATED;
```

### Вопрос 2: Append Optimized таблицы (AO tables) плюсы и минусы

**Плюсы:**
- Лучшая компрессия (AO с компрессией)
- Быстрые операции добавления (INSERT)
- Меньше использование дискового пространства
- Хороши для OLAP нагрузок

**Минусы:**
- Медленнее чтение в некоторых случаях
- DELETE операции работают медленнее (добавляется visibility map)
- UPDATE неэффективен (работает как DELETE+INSERT)
- Нужна VACUUM для очистки

```sql
-- Обычная таблица (Heap)
CREATE TABLE regular_table (id INT, data TEXT)
DISTRIBUTED BY (id);

-- Append Optimized таблица
CREATE TABLE ao_table (id INT, data TEXT)
WITH (appendonly=true)
DISTRIBUTED BY (id);

-- AO с компрессией
CREATE TABLE compressed_table (id INT, data TEXT)
WITH (appendonly=true, compresstype=zlib, compresslevel=5)
DISTRIBUTED BY (id);

-- Проверить тип таблицы
SELECT relname, relstorage 
FROM pg_class 
WHERE relname = 'ao_table';
-- relstorage: a = append-optimized, h = heap (обычная)
```

---

## 💻 Практика

### Условие для последующих задач:

**Описание:**
Даны две таблицы: `clients` (клиенты) и `payments` (платежи).

**Структура:**

```sql
CREATE TABLE clients (
  client_id INT NOT NULL,        
  client_name TEXT               
);

-- Данные:
-- 123 | Иванов И.И.
-- 234 | Петров П.П.

CREATE TABLE payments (
  payment_id INT PRIMARY KEY,    
  client_id INT,                 
  payment_ts TIMESTAMP,          
  payment_amt DECIMAL(10, 2),    
  payment_descr TEXT             
);

-- Данные:
-- 1 | 123 | 2025-10-01 12:21:12 | 100 | NULL
-- 2 | 123 | 2024-10-01 14:13:12 | 200 | Покупка
-- 3 | NULL| 2025-10-02 16:21:12 | 300 | Техническая операция
-- 4 | 234 | 2025-11-01 18:13:12 | 400 | NULL
-- 5 | 234 | 2025-10-01 12:21:12 | 500 | Снятие наличных
```

---

### Задача 1: Последний платеж каждого клиента

**Задача:**
Для каждого клиента вывести сумму и дату последнего платежа

**Решение:**

```sql
SELECT 
    c.client_id, 
    c.client_name,
    p.payment_amt,
    p.payment_ts
FROM clients c
LEFT JOIN (
    SELECT 
        client_id, 
        payment_amt, 
        payment_ts,
        ROW_NUMBER() OVER (PARTITION BY client_id ORDER BY payment_ts DESC) as rn
    FROM payments
) p ON c.client_id = p.client_id
WHERE p.rn = 1 OR p.rn IS NULL;
```

---

### Задача 2: Клиенты без платежей

**Задача:**
Вывести всех клиентов, у которых нет ни одного платежа

**Решение:**

```sql
SELECT DISTINCT c.client_id, c.client_name
FROM clients c
LEFT JOIN payments p ON c.client_id = p.client_id
WHERE p.payment_id IS NULL;
```

---

### Задача 3: Клиенты с множественными платежами и ограничением суммы

**Задача:**
Вывести клиентов с более чем 10 платежами, у которых нет платежей свыше 10000

**Решение:**

```sql
WITH client_stats AS (
    SELECT 
        c.client_id,
        c.client_name,
        COUNT(p.payment_id) as payment_count,
        MAX(p.payment_amt) as max_payment
    FROM clients c
    LEFT JOIN payments p ON c.client_id = p.client_id
    GROUP BY c.client_id, c.client_name
)
SELECT client_id, client_name
FROM client_stats
WHERE payment_count > 10 
  AND max_payment < 10000;
```

---

### Задача 4: Дубликаты клиентов по ФИО

**Задача:**
Вывести клиентов с одинаковым ФИО в формате: `NAME | ID1 | ID2`

**Решение:**

```sql
SELECT 
    c1.client_name,
    c1.client_id as CLIENT_ID_1,
    c2.client_id as CLIENT_ID_2
FROM clients c1
JOIN clients c2 
    ON c1.client_name = c2.client_name 
    AND c1.client_id < c2.client_id
ORDER BY c1.client_name, c1.client_id;
```

---

### Задача 5+5*: Удаление дубликатов платежей

**Задача:**
Удалить дубли по `CLIENT_ID + PAYMENT_TS`. *В приоритете оставить записи с заполненным `PAYMENT_DESCR`

**Решение:**

```sql
DELETE FROM payments
WHERE payment_id NOT IN (
    SELECT payment_id
    FROM (
        SELECT 
            payment_id,
            ROW_NUMBER() OVER (
                PARTITION BY client_id, payment_ts 
                ORDER BY PAYMENT_DESCR DESC NULLS LAST, payment_id
            ) as rn
        FROM payments
    ) t
    WHERE rn = 1
);
```

---

### Задача 6: TOP 10 клиентов по сумме

**Задача:**
Вывести ТОП 10 клиентов по общей сумме операций за все время

**Решение:**

```sql
SELECT 
    c.client_id,
    c.client_name,
    COUNT(p.payment_id) as payment_count,
    SUM(p.payment_amt) as total_amount,
    AVG(p.payment_amt) as avg_amount,
    MIN(p.payment_ts) as first_payment,
    MAX(p.payment_ts) as last_payment
FROM clients c
LEFT JOIN payments p ON c.client_id = p.client_id
GROUP BY c.client_id, c.client_name
ORDER BY total_amount DESC NULLS LAST
LIMIT 10;
```

---

## 🔑 Ключевые концепции

### Оконные функции
- `ROW_NUMBER()` - порядковый номер (может быть 1, 2, 2, 4 при дублях)
- `RANK()` - ранг с пробелами (1, 2, 2, 4)
- `DENSE_RANK()` - ранг без пробелов (1, 2, 2, 3)

### Greenplum особенности
- Распределенная СУБД на основе PostgreSQL
- Лучше для OLAP (аналитика), чем для OLTP
- Поддерживает параллелизм запросов
- Нужно внимательно выбирать ключ распределения

---

[← Вернуться в README](../README.md)
