# 📡 Ростелеком

Вопросы с собеседований в Ростелеком.

**Стек:** SQL, ClickHouse, Airflow, CDC

---

## 📖 Теория

### Вопрос 1: CDC (Change Data Capture) на PostgreSQL

Change Data Capture - механизм отслеживания изменений в базе.

**Методы в PostgreSQL:**

1. **Trigger-based CDC**
```sql
CREATE TABLE events_log (
    id SERIAL,
    table_name TEXT,
    operation TEXT,
    record_data JSONB,
    timestamp TIMESTAMP DEFAULT NOW()
);

CREATE TRIGGER employees_changes
AFTER INSERT OR UPDATE OR DELETE ON employees
FOR EACH ROW EXECUTE FUNCTION log_changes();
```

2. **Write-Ahead Log (WAL)**
- PostgreSQL пишет все изменения в WAL
- Можно использовать инструменты типа pglogical

3. **Logical Replication**
```sql
CREATE PUBLICATION pub FOR TABLE employees;
```

### Вопрос 2: Оптимизация ClickHouse

- Используй MergeTree движок
- Партиционирование по времени
- Первичный ключ для фильтрации
- Компрессия данных
- Материализованные представления

### Вопрос 3: Физические типы JOIN

- Hash Join (частый случай)
- Sort Merge Join (для отсортированных)
- Nested Loop Join (редко, для маленьких таблиц)

---

[← Вернуться в README](../README.md)
