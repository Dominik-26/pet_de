# 🚗 Лада

Вопросы с собеседований в Лада.

**Стек:** BI, SQL Optimization, Data Warehouse

---

## 📖 Теория

### Вопрос 1: Методология моделирования данных

**Основные подходы:**

1. **Star Schema (звезда)**
```
         Fact_Sales
            ↙  ↓  ↘
      Dim_Date  Dim_Product  Dim_Customer
```
- Факт таблица в центре
- Измерения по краям
- Хорош для OLAP

2. **Snowflake Schema (снежинка)**
```
         Fact_Sales
            ↙  ↓  ↘
      Dim_Date  Dim_Product  Dim_Category
                                 ↓
                            Dim_Subcategory
```
- Нормализованные измерения
- Меньше памяти
- Больше JOIN'ов

3. **3NF (Third Normal Form)**
- Полная нормализация
- Для OLTP
- Более сложные запросы

### Вопрос 2: Переход с Vertica на Greenplum

**Учитывать:**
- Синтаксис может отличаться (особенно для оконных функций)
- Greenplum на основе PostgreSQL
- Нужно перенести функции и хранимые процедуры
- Проверить тип распределения данных
- Переустроить индексы

---

## 💻 Практика

### Задача 1: Оптимизация запросов

```sql
-- ПЛОХО: функция в WHERE
SELECT * FROM orders
WHERE YEAR(order_date) = 2024;

-- ХОРОШО: диапазон дат
SELECT * FROM orders
WHERE order_date >= '2024-01-01' AND order_date < '2025-01-01';

-- ПЛОХО: несколько условий
SELECT * FROM orders WHERE id NOT IN (SELECT id FROM deleted);

-- ХОРОШО: LEFT JOIN с IS NULL
SELECT o.* FROM orders o
LEFT JOIN deleted d ON o.id = d.id
WHERE d.id IS NULL;
```

---

[← Вернуться в README](../README.md)
