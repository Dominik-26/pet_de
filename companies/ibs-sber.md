[← На главную](../README.md)

# 🏦 СБЕР IBS

Вопросы с собеседований в СБЕР IBS.

**Стек:** SQL, Joins, ETL, Data Engineering, Python

---

## 💻 Практика

### Задача 1: JOIN операции - количество строк результата

**Описание:**

Даны две таблицы:

```sql
CREATE TABLE tab1 (id INT);
INSERT INTO tab1 (id) VALUES (1), (2), (3), (4), (5);

CREATE TABLE tab2 (id INT);
INSERT INTO tab2 (id) VALUES (3), (4), (5), (6), (7);
```

**Вопрос:** Сколько строк выдаст запрос при соединении tab1 с tab2 по полю id?

**Варианты:**
- a) LEFT JOIN
- b) RIGHT JOIN
- c) INNER JOIN
- d) FULL JOIN
- e) CROSS JOIN

**Ответы:**

| Тип JOIN | Количество строк | Объяснение |
|----------|---|---|
| LEFT JOIN | 5 | Все строки из левой таблицы (tab1): 1, 2, 3, 4, 5 |
| RIGHT JOIN | 5 | Все строки из правой таблицы (tab2): 3, 4, 5, 6, 7 |
| INNER JOIN | 3 | Пересечение (совпадают): 3, 4, 5 |
| FULL JOIN | 7 | Объединение всех строк: 1, 2, 3, 4, 5, 6, 7 |
| CROSS JOIN | 25 | Декартово произведение: 5 × 5 = 25 строк |

**Детальная демонстрация LEFT JOIN:**

```sql
-- Результат LEFT JOIN
SELECT tab1.id as tab1_id, tab2.id as tab2_id 
FROM tab1 LEFT JOIN tab2 ON tab1.id = tab2.id;

-- Вывод:
-- tab1_id | tab2_id
-- --------|--------
--    1    |  NULL
--    2    |  NULL
--    3    |   3
--    4    |   4
--    5    |   5
-- ИТОГО: 5 строк
```

---

### Задача 2: NULL в условиях WHERE

**Задачи:**

**Задача 2.1:** Создана таблица tab3:

```sql
CREATE TABLE tab3 (id INT);
INSERT INTO tab3 (id) VALUES (1), (2), (3), (4), (NULL), (6);
```

Что вернет запрос?

```sql
SELECT COUNT(1) FROM tab3 WHERE id NOT BETWEEN -1 AND 6;
```

**Ответ:** 0 

**Объяснение:**

```
tab3: (1, 2, 3, 4, NULL, 6)

Условие: id NOT BETWEEN -1 AND 6
- id=1:    BETWEEN = TRUE  → NOT TRUE = FALSE (не выбирается)
- id=2:    BETWEEN = TRUE  → NOT TRUE = FALSE (не выбирается)
- id=3:    BETWEEN = TRUE  → NOT TRUE = FALSE (не выбирается)
- id=4:    BETWEEN = TRUE  → NOT TRUE = FALSE (не выбирается)
- id=NULL: BETWEEN = NULL  → NOT NULL = NULL  (не выбирается!)
- id=6:    BETWEEN = TRUE  → NOT TRUE = FALSE (не выбирается)

Результат: 0 строк (NULL в WHERE условии никогда не выбирается)
```

**Задача 2.2:** Что вернет запрос?

```sql
SELECT 1 > NULL;
```

**Ответ:** NULL

**Важные правила с NULL:**

```sql
-- Сравнения с NULL всегда возвращают NULL
SELECT 1 > NULL;          -- NULL
SELECT 1 = NULL;          -- NULL
SELECT 1 < NULL;          -- NULL
SELECT NULL = NULL;       -- NULL (не TRUE!)

-- Для проверки NULL используйте IS NULL
SELECT NULL IS NULL;      -- TRUE
SELECT 1 IS NULL;         -- FALSE
SELECT NULL IS NOT NULL;  -- FALSE

-- Функция COALESCE для замены NULL
SELECT COALESCE(NULL, 0);        -- 0
SELECT COALESCE(NULL, NULL, 5);  -- 5

-- WHERE не выбирает строки с NULL
SELECT * FROM tab WHERE id = NULL;        -- Ничего не вернет
SELECT * FROM tab WHERE id IS NULL;       -- Вернет строки с NULL
SELECT * FROM tab WHERE id IS NOT NULL;   -- Вернет строки без NULL
```

---

### Задача 3: ETL процесс - Загрузка истории изменений cash_report в cash_hist

**Описание:**

Разработан ежедневный ETL-процесс, который должен загружать данные о кассовых остатках из таблицы `cash_report` в историческую таблицу `cash_hist`.

**Таблица cash_report (ежедневный отчет):**
```sql
CREATE TABLE cash_report (
    client_id TEXT,
    cash DECIMAL,
    dtrepdate DATE
);
```

**Таблица cash_hist (историческая, с датами действия):**
```sql
CREATE TABLE cash_hist (
    client_id TEXT,
    cash DECIMAL,
    eff_from DATE,      -- дата начала действия
    eff_to DATE         -- дата конца действия (NULL = текущее значение)
);

-- Актуальной считается запись, где eff_to IS NULL
```

**Требования:**

1. Вставить строки из cash_report в cash_hist только для клиентов, у которых значение cash изменилось по сравнению с текущей актуальной записью
2. Закрыть (проставить eff_to = CURRENT_DATE - 1) старые актуальные записи для клиентов, у которых сегодня изменился cash

**Решение:**

```sql
-- ШАГ 1: Вставить новые записи для клиентов, у которых изменился cash
INSERT INTO cash_hist (client_id, cash, eff_from, eff_to)
SELECT 
    cr.client_id,
    cr.cash,
    CURRENT_DATE as eff_from,
    NULL as eff_to
FROM cash_report cr
INNER JOIN (
    -- Получить актуальные (текущие) значения для каждого клиента
    SELECT client_id, cash
    FROM cash_hist
    WHERE eff_to IS NULL
) ch ON ch.client_id = cr.client_id
WHERE cr.dtrepdate = CURRENT_DATE
  AND cr.cash != ch.cash;  -- вставляем только если значение изменилось


-- ШАГ 2: Закрыть старые актуальные записи для клиентов, у которых сегодня поменялся cash
UPDATE cash_hist
SET eff_to = CURRENT_DATE - 1
WHERE eff_to IS NULL
  AND eff_from < CURRENT_DATE
  AND client_id IN (
    -- Список клиентов, у которых сегодня есть данные в cash_report
    SELECT DISTINCT client_id 
    FROM cash_report 
    WHERE dtrepdate = CURRENT_DATE
  )
  AND (client_id, cash) IN (
    -- Только те записи, которые отличаются от сегодняшних данных
    SELECT ch.client_id, ch.cash
    FROM cash_hist ch
    INNER JOIN cash_report cr ON ch.client_id = cr.client_id
    WHERE ch.eff_to IS NULL
      AND cr.dtrepdate = CURRENT_DATE
      AND ch.cash != cr.cash
  );
```

**Пример работы процесса:**

```
День 1 (2024-01-01):
- Новый клиент KREDE с cash = 165161

Таблица cash_hist после загрузки:
| client_id | cash   | eff_from   | eff_to |
|-----------|--------|-----------|--------|
| KREDE     | 165161 | 2024-01-01 | NULL   |

---

День 2 (2024-01-02):
- KREDE: cash изменился на 611 (было 165161)

Действия:
1. INSERT новую запись: KREDE, 611, 2024-01-02, NULL
2. UPDATE старую запись: SET eff_to = 2024-01-01 где eff_to IS NULL

Таблица cash_hist после загрузки:
| client_id | cash   | eff_from   | eff_to     |
|-----------|--------|-----------|------------|
| KREDE     | 165161 | 2024-01-01 | 2024-01-01 |
| KREDE     | 611    | 2024-01-02 | NULL       |

(Первая запись закрыта, вторая активна)

---

День 3 (2024-01-03):
- KREDE: cash остался 611 (не изменился)

Действия:
1. INSERT не выполняется (значение не изменилось)
2. UPDATE не выполняется

Таблица cash_hist остается без изменений:
| client_id | cash   | eff_from   | eff_to     |
|-----------|--------|-----------|------------|
| KREDE     | 165161 | 2024-01-01 | 2024-01-01 |
| KREDE     | 611    | 2024-01-02 | NULL       |
```

---

### Задача 4: Функция "Дерево" (pyramid)

**Задача:**

Написать функцию `tree(n: int)`, которая выводит треугольник из звездочек убывающего размера.

**Примеры вывода:**

```python
tree(3):
*****
 ***
  *

tree(5):
*********
 *******
  *****
   ***
    *
```

**Решение:**

```python
def tree(n: int) -> None:
    """
    Выводит треугольник из звездочек.
    
    На каждой строке i (от 0 до n-1):
    - Отступ: i пробелов
    - Звездочки: 2*(n-i)-1 штук
    
    Time: O(n^2)
    Space: O(1)
    """
    for i in range(n):
        spaces = ' ' * i
        # Количество звезд уменьшается на 2 с каждой строкой
        stars = '*' * (2 * (n - i) - 1)
        print(spaces + stars)


# Альтернативное решение (компактнее)
def tree_compact(n: int) -> None:
    for i in range(n):
        print(' ' * i + '*' * (2 * (n - i) - 1))


# Математика:
# i=0: spaces=0, stars = 2*(n-0)-1 = 2n-1    (максимум)
# i=1: spaces=1, stars = 2*(n-1)-1 = 2n-3
# i=2: spaces=2, stars = 2*(n-2)-1 = 2n-5
# ...
# i=n-1: spaces=n-1, stars = 2*(n-(n-1))-1 = 2*1-1 = 1  (минимум)


# Тесты
print("tree(3):")
tree(3)

print("\ntree(5):")
tree(5)

print("\ntree(1):")
tree(1)  # Вывод: *
```

**Анализ сложности:**
- **Временная сложность:** O(n²) - два вложенных цикла по строкам и символам
- **Пространственная сложность:** O(n) - строка максимум содержит 2n-1 символов

---

[← На главную](../README.md)