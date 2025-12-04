# 🏦 СБЕР IBS

Вопросы с собеседований в СБЕР IBS.

**Стек:** SQL, Joins, ETL, Data Engineering

---

## 💻 Практика

### Задача 1: JOIN операции - количество строк

**Описание:**

Даны три таблицы:
- tab1: (1, 2, 3, 4, 5)
- tab2: (3, 4, 5, 6, 7)
- tab3: (1, 2, 3, 4, NULL, 6)

**Вопрос:** Сколько строк выдаст запрос при разных типах JOIN?

**Решение:**

```sql
-- a) LEFT JOIN: все строки из LEFT таблицы
SELECT COUNT(*) FROM tab1 LEFT JOIN tab2 ON tab1.id = tab2.id;
-- Ответ: 5 (все из tab1: 1, 2, 3, 4, 5)

-- b) RIGHT JOIN: все строки из RIGHT таблицы
SELECT COUNT(*) FROM tab1 RIGHT JOIN tab2 ON tab1.id = tab2.id;
-- Ответ: 5 (все из tab2: 3, 4, 5, 6, 7)

-- c) INNER JOIN: пересечение
SELECT COUNT(*) FROM tab1 INNER JOIN tab2 ON tab1.id = tab2.id;
-- Ответ: 3 (пересечение: 3, 4, 5)

-- d) FULL JOIN: объединение
SELECT COUNT(*) FROM tab1 FULL JOIN tab2 ON tab1.id = tab2.id;
-- Ответ: 7 (объединение: 1, 2, 3, 4, 5, 6, 7)

-- e) CROSS JOIN: декартово произведение
SELECT COUNT(*) FROM tab1 CROSS JOIN tab2;
-- Ответ: 25 (5 * 5)
```

**Детальное объяснение LEFT JOIN:**

```sql
-- tab1: 1, 2, 3, 4, 5
-- tab2: 3, 4, 5, 6, 7

LEFT JOIN результат:
-- tab1.id=1, tab2.id=NULL (1 не в tab2)
-- tab1.id=2, tab2.id=NULL (2 не в tab2)
-- tab1.id=3, tab2.id=3  (оба совпадают)
-- tab1.id=4, tab2.id=4  (оба совпадают)
-- tab1.id=5, tab2.id=5  (оба совпадают)
-- ИТОГО: 5 строк
```

---

### Задача 2: NULL в условиях

**Задача:**

Что вернет запрос?

```sql
SELECT COUNT(1) FROM tab3 WHERE id NOT BETWEEN -1 AND 6;
```

**Ответ:** 0 строк

**Объяснение:**

```
tab3: (1, 2, 3, 4, NULL, 6)

Условие: id NOT BETWEEN -1 AND 6
- id=1: BETWEEN -1 AND 6 = TRUE -> NOT TRUE = FALSE
- id=2: BETWEEN -1 AND 6 = TRUE -> NOT TRUE = FALSE
- id=3: BETWEEN -1 AND 6 = TRUE -> NOT TRUE = FALSE
- id=4: BETWEEN -1 AND 6 = TRUE -> NOT TRUE = FALSE
- id=NULL: BETWEEN -1 AND 6 = NULL -> NOT NULL = NULL
- id=6: BETWEEN -1 AND 6 = TRUE -> NOT TRUE = FALSE

WHERE NULL не выбирает строку!
РЕЗУЛЬТАТ: 0 строк
```

**Важно помнить про NULL:**

```sql
-- select 1 > NULL
-- Ответ: NULL (не TRUE, не FALSE)

-- select 1 = NULL
-- Ответ: NULL

-- select NULL IS NULL
-- Ответ: TRUE

-- select COALESCE(NULL, 0) = 0
-- Ответ: TRUE
```

---

### Задача 3: ETL процесс - cash_report → cash_hist

**Описание:**

Наполнить историческую таблицу по счетам на основе ежедневной загрузки данных.

**Условия:**
1. Вставить строки из cash_report в cash_hist только для клиентов, у которых изменился cash
2. Закрыть (set eff_to = current_date - 1) старые актуальные строки

**Таблицы:**

```sql
CREATE TABLE cash_report (
    client_id TEXT,
    cash DECIMAL,
    dtrepdate DATE
);

CREATE TABLE cash_hist (
    client_id TEXT,
    cash DECIMAL,
    eff_from DATE,
    eff_to DATE
);

-- eff_to IS NULL означает актуальную запись
```

**Решение:**

```sql
-- ШАГ 1: Вставить новые данные где изменился cash
INSERT INTO cash_hist (client_id, cash, eff_from, eff_to)
SELECT 
    cr.client_id,
    cr.cash,
    CURRENT_DATE as eff_from,
    NULL as eff_to
FROM cash_report cr
JOIN (
    -- Получить актуальные (последние) записи
    SELECT client_id, cash
    FROM cash_hist
    WHERE eff_to IS NULL
) ch ON ch.client_id = cr.client_id
WHERE cr.dtrepdate = CURRENT_DATE
  AND cr.cash != ch.cash;  -- только если значение изменилось


-- ШАГ 2: Закрыть старые актуальные записи
UPDATE cash_hist
SET eff_to = CURRENT_DATE - 1
WHERE eff_to IS NULL
  AND client_id IN (
    SELECT DISTINCT client_id 
    FROM cash_report 
    WHERE dtrepdate = CURRENT_DATE
  )
  AND eff_from < CURRENT_DATE;
```

**Пример работы:**

```
День 1 (2024-01-01):
- KREDE: 165161 → INSERT INTO cash_hist

cash_hist:
| client_id | cash   | eff_from   | eff_to |
|-----------|--------|-----------|--------|
| KREDE     | 165161 | 2024-01-01 | NULL   |

День 2 (2024-01-02):
- KREDE: 611 (изменился с 165161)
  - INSERT новую запись
  - UPDATE старую (set eff_to = 2024-01-01)

cash_hist:
| client_id | cash   | eff_from   | eff_to     |
|-----------|--------|-----------|------------|
| KREDE     | 165161 | 2024-01-01 | 2024-01-01 |
| KREDE     | 611    | 2024-01-02 | NULL       |
```

---

### Задача 4: Функция "Дерево"

**Задача:**

Написать функцию `tree(n)`, которая выводит треугольник из звездочек.

```python
tree(3) выводит:
*****
 ***
  *

tree(5) выводит:
*********
 *******
  *****
   ***
    *
```

**Решение:**

```python
def tree(n: int):
    for i in range(n):
        spaces = i * " "
        # Количество звезд: от (2n-1) до 1 с шагом -2
        num_stars = 1 + 2 * (n - 1 - i)
        stars = num_stars * "*"
        print(spaces + stars)


# Математика:
# i=0: spaces=0, stars = 1 + 2*(n-1-0) = 1 + 2*(n-1) = 2n-1
# i=1: spaces=1, stars = 1 + 2*(n-1-1) = 1 + 2*(n-2) = 2n-3
# i=2: spaces=2, stars = 1 + 2*(n-1-2) = 1 + 2*(n-3) = 2n-5
# ...
# i=n-1: spaces=n-1, stars = 1 + 2*(0) = 1


# Альтернативное решение
def tree_v2(n: int):
    for i in range(n):
        print(' ' * i + '*' * (2 * (n - i) - 1))


# Тесты
tree(3)
tree(5)
```

---

### Задача 5: Инвертирование словаря

**Задача:**

Написать функцию которая инвертирует ключи и значения словаря.

```python
def invert_dict(input_dict: dict) -> dict:
    \"\"\"Инвертирует ключи и значения словаря.\"\"\"
    return {v: k for k, v in input_dict.items()}


# Пример
d = {'a': 1, 'b': 2, 'c': 3}
inverted = invert_dict(d)
# Результат: {1: 'a', 2: 'b', 3: 'c'}


# Если есть дубли в значениях
d = {'a': 1, 'b': 1, 'c': 2}
# Будет перезапись: {1: 'b', 2: 'c'}
```

---

[← Вернуться в README](../README.md)
