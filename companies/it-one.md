[← На главную](../README.md)

# 🏢 IT One

Вопросы с собеседований в IT One.

**Стек:** SQL, T-SQL, MS SQL Server, Window Functions

---

## 📖 Теория

### 📊 SQL и Базы Данных

#### Вопрос 1: Порядок выполнения операторов в SELECT запросе?

**Ответ:**

**Есть SELECT запрос со всеми стандартными операторами (select, from, where, group by и т.д.), какой порядок выполнения этих операторов?**

**Порядок выполнения:**

1. **FROM** — определение источников данных (таблицы, джойны)
2. **WHERE** — фильтрация строк до группировки
3. **GROUP BY** — группировка данных
4. **HAVING** — фильтрация после группировки
5. **OVER** — оконные функции (window functions)
6. **SELECT** — выбор и вычисление колонок
7. **ORDER BY** — сортировка результата
8. **LIMIT/OFFSET** — ограничение количества строк

**Схема выполнения:**

```sql
SELECT column1, SUM(column2)  -- 6. Выбор колонок
FROM table1                    -- 1. Источник данных
WHERE condition                -- 2. Фильтрация строк
GROUP BY column1               -- 3. Группировка
HAVING SUM(column2) > 100      -- 4. Фильтрация групп
ORDER BY column1               -- 7. Сортировка
LIMIT 10                       -- 8. Ограничение
```

**Почему важно знать порядок:**

- WHERE выполняется до GROUP BY → нельзя использовать агрегаты в WHERE
- HAVING выполняется после GROUP BY → можно использовать агрегаты
- SELECT выполняется после GROUP BY → алиасы из SELECT недоступны в WHERE
- ORDER BY выполняется последним → можно использовать алиасы из SELECT

**Примеры:**

```sql
-- ❌ НЕПРАВИЛЬНО: агрегат в WHERE
SELECT dept, COUNT(*) as cnt
FROM employees
WHERE COUNT(*) > 5  -- Ошибка!
GROUP BY dept;

-- ✅ ПРАВИЛЬНО: агрегат в HAVING
SELECT dept, COUNT(*) as cnt
FROM employees
GROUP BY dept
HAVING COUNT(*) > 5;

-- ❌ НЕПРАВИЛЬНО: алиас из SELECT в WHERE
SELECT salary * 1.1 as new_salary
FROM employees
WHERE new_salary > 50000;  -- Ошибка!

-- ✅ ПРАВИЛЬНО: алиас в ORDER BY
SELECT salary * 1.1 as new_salary
FROM employees
WHERE salary * 1.1 > 50000
ORDER BY new_salary;
```

---

## 💻 Практика

### Задача 1: Расчёт остатков по операциям счёта с использованием Window Functions

**Условие:**

Есть таблица с операциями по счету:

```sql
CREATE TABLE #OperPart
(
    OperationID numeric(15,0)   -- Уникальный идентификатор операции
    ,CharType int                -- Тип операции (-1: пополнение, 1: списание)
    ,OperDate datetime           -- Дата операции
    ,Qty numeric(28,10)          -- Сумма операции
    ,Indatetime datetime         -- Фактическая дата совершения операции
    ,Rest numeric(28,10)         -- Остаток (нужно заполнить)
)
```

**Данные:**

```sql
INSERT INTO #OperPart VALUES( 33581974000, 1, '20210820 0:00:00.000', 1000011.0000000000, '20210820 13:10:25.700', 0 )
INSERT INTO #OperPart VALUES( 33582024800, -1, '20210820 0:00:00.000', 1000011.1100000000, '20210820 13:51:08.903', 0 )
INSERT INTO #OperPart VALUES( 33582208700, 1, '20210820 0:00:00.000', 825000.1500000000, '20210820 15:33:38.776', 0 )
INSERT INTO #OperPart VALUES( 33582407110, -1, '20210820 0:00:00.000', 825000.0000000000, '20210820 16:29:39.980', 0 )
INSERT INTO #OperPart VALUES( 33582408610, 1, '20210820 0:00:00.000', 1000011.0000000000, '20210820 16:34:53.183', 0 )
INSERT INTO #OperPart VALUES( 33582419620, -1, '20210820 0:00:00.000', 1000011.0000000000, '20210820 17:09:24.250', 0 )
INSERT INTO #OperPart VALUES( 33582519290, 1, '20210820 0:00:00.000', 15000.0000000000, '20210820 19:57:20.546', 0 )
```

**Остаток на начало дня 20.08.2021 по счету:** 1000868.31

**Задача:**

Для каждой операции в таблице #OperPart заполнить поле Rest актуальным остатком (остаток после совершения данной операции).

**Логика:**

- CharType = -1 → операция пополнения счета (добавляем сумму)
- CharType = 1 → операция списания со счета (вычитаем сумму)

**Решение:**

```sql
WITH calcul_sum AS (
    SELECT
        OperationID,
        1000868.31 + SUM(Qty * CharType * (-1))
            OVER (ORDER BY Indatetime
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS calcul_rest,
        CharType,
        OperDate,
        Qty,
        Indatetime
    FROM #OperPart
)
UPDATE #OperPart
SET Rest = calcul_sum.calcul_rest
FROM calcul_sum
WHERE #OperPart.OperationID = calcul_sum.OperationID
```

**Объяснение решения:**

1. **CTE (calcul_sum):**
   - Используем оконную функцию SUM() OVER()
   - Qty * CharType * (-1) — преобразуем операции в изменения остатка
   - ORDER BY Indatetime — сортируем по времени совершения операции
   - ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW — накопительная сумма от начала до текущей строки
   - Добавляем к начальному остатку (1000868.31)

2. **UPDATE:**
   - Обновляем таблицу #OperPart значениями из CTE
   - Джойним по OperationID

**Альтернативное решение (без CTE):**

```sql
UPDATE #OperPart
SET Rest = 1000868.31 + (
    SELECT SUM(op2.Qty * op2.CharType * (-1))
    FROM #OperPart op2
    WHERE op2.Indatetime <= #OperPart.Indatetime
)
```

---

### Задача 2: Оптимизация запроса последних 1000 записей из большой таблицы аудита

**Условие:**

Есть таблица аудита с ~1,000,000,000 записей. Нужно написать запрос, который вернёт последние 1000 записей. Запрос будет выполняться параллельно более 100 пользователями.

```sql
CREATE TABLE T_AUDIT (
    f_ID INT IDENTITY PRIMARY KEY,
    f_Date DATETIME,
    f_Message VARCHAR(255)
)
```

**Задача:** Написать эффективный запрос для получения последних 1000 записей.

**Решение:**

```sql
SELECT
    f_ID,
    f_Date,
    f_Message
FROM T_AUDIT
ORDER BY f_ID DESC
LIMIT 1000
```

**Почему это решение эффективно:**

1. **Индекс на PRIMARY KEY:**
   - f_ID — PRIMARY KEY, значит автоматически создан кластеризованный индекс
   - Данные физически отсортированы по f_ID
   - ORDER BY f_ID использует индекс

2. **Без полного сканирования:**
   - Индекс позволяет быстро найти последние записи
   - LIMIT 1000 ограничивает выборку сразу
   - Не нужно сканировать всю таблицу

3. **Параллельное выполнение:**
   - Индекс обеспечивает быстрый доступ
   - Каждый пользователь получает результат за O(log n + 1000)
   - Блокировки минимальны (чтение)

**Оптимизации для высокой нагрузки (100+ пользователей):**

**1. Использование NOLOCK (грязное чтение):**

```sql
SELECT
    f_ID,
    f_Date,
    f_Message
FROM T_AUDIT WITH (NOLOCK)
ORDER BY f_ID DESC
LIMIT 1000
```

**Преимущества:**
- Нет блокировок на чтение
- Максимальная производительность
- Подходит для аудита (точность не критична)

**Недостатки:**
- Может вернуть uncommitted данные
- Может пропустить строки или показать дубликаты

**2. Кеширование максимального ID:**

```sql
-- Создать таблицу для кеша
CREATE TABLE T_AUDIT_MAX_ID (
    max_id INT,
    updated_at DATETIME
)

-- Периодически обновлять (каждые 10 секунд)
UPDATE T_AUDIT_MAX_ID
SET max_id = (SELECT MAX(f_ID) FROM T_AUDIT),
    updated_at = GETDATE()

-- Запрос с использованием кеша
DECLARE @max_id INT
SELECT @max_id = max_id FROM T_AUDIT_MAX_ID

SELECT
    f_ID,
    f_Date,
    f_Message
FROM T_AUDIT
WHERE f_ID > @max_id - 1000
ORDER BY f_ID DESC
```

**3. Материализованное представление (Indexed View):**

```sql
-- Создать индексированное представление
CREATE VIEW V_AUDIT_LAST_1000
WITH SCHEMABINDING
AS
SELECT TOP 1000
    f_ID,
    f_Date,
    f_Message
FROM dbo.T_AUDIT
ORDER BY f_ID DESC

-- Создать кластеризованный индекс
CREATE UNIQUE CLUSTERED INDEX IX_V_AUDIT_LAST_1000
ON V_AUDIT_LAST_1000(f_ID)

-- Использование
SELECT * FROM V_AUDIT_LAST_1000
```

**4. Партиционирование таблицы:**

```sql
-- Партиция по дате или диапазону ID
-- Последняя партиция содержит свежие данные
-- Запрос обращается только к последней партиции
```

**Сравнение подходов:**

| Подход | Производительность | Точность | Сложность |
|--------|-------------------|----------|-----------|
| **Базовый (с индексом)** | Хорошо | 100% | Простой |
| **С NOLOCK** | Отлично | ~99% | Простой |
| **С кешем max_id** | Отлично | 100% | Средняя |
| **Indexed View** | Отлично | 100% | Средняя |
| **Партиционирование** | Отлично | 100% | Сложная |

**Рекомендация:**

Для задачи с 100+ параллельными пользователями лучший вариант:

```sql
SELECT TOP 1000
    f_ID,
    f_Date,
    f_Message
FROM T_AUDIT WITH (NOLOCK)
ORDER BY f_ID DESC
```

**Преимущества:**
- Минимальная нагрузка на сервер
- Нет блокировок
- Быстрое выполнение
- Для аудита допустима небольшая неточность
