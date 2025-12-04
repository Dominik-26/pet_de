# 📋 Бюро

Вопросы с собеседований в Бюро.

**Стек:** SQL, Airflow, Analytics

---

## 📖 Теория

### Вопрос 1: GROUP BY vs HAVING

```sql
-- GROUP BY - фильтрует строки ДО агрегации
SELECT department, COUNT(*) as cnt
FROM employees
WHERE salary > 50000  -- фильтр ДО группировки
GROUP BY department;

-- HAVING - фильтрует ДО вывода, ПОСЛЕ агрегации
SELECT department, COUNT(*) as cnt
FROM employees
GROUP BY department
HAVING COUNT(*) > 5;  -- фильтр ПОСЛЕ агрегации
```

### Вопрос 2: Оконные функции vs Агрегация

```sql
-- Агрегация - уменьшает количество строк
SELECT department, SUM(salary) FROM employees GROUP BY department;
-- Результат: 3 строки (3 department'а)

-- Оконная функция - сохраняет строки
SELECT *, SUM(salary) OVER (PARTITION BY department) FROM employees;
-- Результат: все строки с добавленным полем
```

### Вопрос 3: Нарастающий итог (Cumulative Sum)

```sql
SELECT 
    order_date,
    amount,
    SUM(amount) OVER (
        ORDER BY order_date 
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) as cumulative_sum
FROM orders
ORDER BY order_date;
```

### Вопрос 4: Ранжирующие функции

- `ROW_NUMBER()` - 1, 2, 3, 4...
- `RANK()` - 1, 2, 2, 4... (с пробелами)
- `DENSE_RANK()` - 1, 2, 2, 3... (без пробелов)
- `LAG()` / `LEAD()` - соседние значения

---

## 💻 Практика

### Задача 1: Физические типы JOIN

```sql
-- Hash Join
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id;

-- Sort Merge Join
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id;

-- Nested Loop Join
SELECT * FROM t1, t2 WHERE t1.id = t2.id;
```

### Задача 2: Идемпотентность в ClickHouse

```sql
-- ReplacingMergeTree для обновления по версии
CREATE TABLE events (
    id UInt32,
    event String,
    version UInt32
)
ENGINE = ReplacingMergeTree(version)
ORDER BY id;
```

---

[← Вернуться в README](../README.md)
