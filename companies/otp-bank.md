[← На главную](../README.md)

# 🏦 ОТП Банк

Вопросы с собеседований в ОТП Банк (Data Engineer позиция).

**Стек:** Greenplum, SQL, Data Warehouse

---

## 📖 Теория

### Вопрос 1: Какие виды распределений данных в Greenplum?

**Ответ:**

В Greenplum существуют три способа распределения данных по segment'ам:

**1. Hash Distribution** (рекомендуется)
- Данные распределяются по хеш-функции от ключа
- Обеспечивает равномерное распределение
- Лучше для больших таблиц

```sql
CREATE TABLE employees (id INT, name TEXT)
DISTRIBUTED BY (id);  -- Распределяет по хешу id
```

**2. Random Distribution**
- Равномерное распределение по случайному принципу
- Используется когда нет хорошего ключа распределения
- Может привести к перекосу при JOIN

```sql
CREATE TABLE temp_data (value INT)
DISTRIBUTED RANDOMLY;
```

**3. Replicated Distribution**
- Копия таблицы на каждом сегменте
- Для малых справочных таблиц
- Исключает shuffle при JOIN

```sql
CREATE TABLE dim_date
DISTRIBUTED REPLICATED;  -- Создается на каждом сегменте
```

---

### Вопрос 2: Append Optimized таблицы (AO) — плюсы и минусы?

**Ответ:**

**Плюсы AO таблиц:**
- ✅ Лучшая компрессия (zlib, lz4) — экономит место ~10x
- ✅ Очень быстрые INSERT операции (оптимизированы для добавления)
- ✅ Меньше использование дискового пространства
- ✅ Идеальны для OLAP нагрузок (добавить и читать)
- ✅ Хорошо масштабируются

**Минусы AO таблиц:**
- ❌ UPDATE неэффективен (работает как DELETE+INSERT)
- ❌ DELETE медленнее (нужно обновлять visibility map)
- ❌ Нужна регулярная VACUUM для очистки
- ❌ Может быть медленнее чтение в некоторых сценариях
- ❌ Нельзя использовать с PRIMARY KEY

```sql
-- Обычная таблица (Heap)
CREATE TABLE regular_table (id INT, data TEXT)
DISTRIBUTED BY (id);

-- Append Optimized таблица
CREATE TABLE ao_table (id INT, data TEXT)
WITH (appendonly=true)
DISTRIBUTED BY (id);

-- AO с компрессией (рекомендуется)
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

### Исходные данные:

**Таблица clients:**

```sql
CREATE TABLE clients (
  client_id INT NOT NULL, -- Идентификатор клиента         
  client_name TEXT -- ФИО клиента              
);

-- 123 | Иванов И.И.
-- 234 | Петров П.П.
```

**Таблица payments:**

```sql
CREATE TABLE payments (
  payment_id INT PRIMARY KEY, -- Идентификатор платежа   
  client_id INT, -- Идентификатор клиента, ссылка на таблицу clients                
  payment_ts TIMESTAMP, -- Дата платежа         
  payment_amt DECIMAL(10, 2), -- Сумма платежа   
  payment_descr TEXT -- Описание платежа            
);

-- 1 | 123 | 2025-10-01 12:21:12 | 100  | NULL
-- 2 | 123 | 2024-10-01 14:13:12 | 200  | Покупка
-- 3 | NULL| 2025-10-02 16:21:12 | 300  | Техническая операция
-- 4 | 234 | 2025-11-01 18:13:12 | 400  | NULL
-- 5 | 234 | 2025-10-01 12:21:12 | 500  | Снятие наличных
```

---

### Задача 1: Последний платеж каждого клиента

**Описание:**

Для каждого клиента вывести сумму и дату последнего платежа.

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

**Описание:**

Вывести всех клиентов, у которых нет ни одного платежа.

**Решение:**

```sql
SELECT DISTINCT c.client_id, c.client_name
FROM clients c
LEFT JOIN payments p ON c.client_id = p.client_id
WHERE p.payment_id IS NULL;
```

---

### Задача 3: Клиенты с количеством платежей и ограничением суммы

**Описание:**

Вывести клиентов, у которых больше 10 платежей и нет ни одного платежа свыше 10000.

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
  AND (max_payment < 10000 OR max_payment IS NULL);
```

---

### Задача 4: Клиенты с одинаковым ФИО

**Описание:**

Вывести клиентов с одинаковым ФИО в формате:
```
CLIENT_NAME | CLIENT_ID_1 | CLIENT_ID_2
Иванов И.И. |         123 |         234
```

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

### Задача 5: Удаление дубликатов платежей

**Описание:**

Удалить дубли по `CLIENT_ID + PAYMENT_TS`. 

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
                ORDER BY payment_id
            ) as rn
        FROM payments
    ) t
    WHERE rn = 1
);
```

---

### Задача 5*: Удаление дубликатов с приоритетом

**Описание:**

Удалить дубли по `CLIENT_ID + PAYMENT_TS`. **В приоритете оставить записи с заполненным PAYMENT_DESCR**.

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

**Пояснение:** `ORDER BY PAYMENT_DESCR DESC NULLS LAST` означает, что при дублях будет выбрана запись с заполненным PAYMENT_DESCR (не NULL), остальные удалятся.

---

### Задача 6: ТОП 10 клиентов по сумме

**Описание:**

Вывести ТОП 10 клиентов по общей сумме операций за все время.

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

[← На главную](../README.md)