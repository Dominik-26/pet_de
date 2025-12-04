# 🏦 СБЕР

Вопросы с собеседований в СБЕР.

**Стек:** SQL, Python, Algorithms, ClickHouse

---

## 📖 Теория

### Вопрос 1: Теория хеш-таблиц в Python

Хеш-таблица в Python реализована как встроенный тип `dict` (словарь).

**Внутреннее устройство:**

Использует две связанные структуры:

1. **Массив записей (entries)** - содержит фактические данные
   - Хеш ключа (hash)
   - Указатель на ключ (key)
   - Указатель на значение (value)
   - Размер = степень двойки

2. **Таблица индексов (indices)** - массив целых чисел
   - Каждая ячейка содержит индекс записи в entries
   - Или -1 означающее "пусто"
   - Размер > количество элементов (для снижения коллизий)

**Как работает поиск?**

```python
# 1. Вычисляется хеш ключа
h = hash(key)

# 2. Вычисляется позиция в индексной таблице
index = h & (table_size - 1)  # table_size = степень двойки

# 3. Проверка
if indices[index] == -1:
    # Ключа нет
    return None
else:
    # Извлекаем значение из entries
    entry = entries[indices[index]]
    if entry.key == key:
        return entry.value
```

**Разрешение коллизий:**
- Использует открытую адресацию с quadratic probing
- При коллизии ищет позицию по формуле: `(h + perturb) & (table_size - 1)`

**Сложность:**
- Вставка: O(1) в среднем
- Поиск: O(1) в среднем
- Удаление: O(1) в среднем
- Пространство: O(n)

### Вопрос 2: Чем генератор и итератор отличаются от обычного цикла for, объявления списка?
### Вопрос 3: Какие есть движки в ClickHouse? Как устроен MergeTree движок в Clickhouse?
### Вопрос 4: Как удалять из таблиц Clickhouse?
### Вопрос 5: Если после DELETE для нескольких строк сделать запуск SELECT, то выведутся ли эти удаленные записи? Всегда ли это так или зависит от движка? 
### Вопрос 6: Отличие driver от executor?
### Вопрос 7: Разница между repartition и coalesce?
### Вопрос 8: Что такие shuffle?
### Вопрос 9: Какие операции вызывают shuffle?
### Вопрос 10: Action и transformation - отличия?
### Вопрос 11:Пример action и transformation?
### Вопрос 12: Оптимизация спарк-джобов как выполнить?
### Вопрос 13: Как чинить перекос данных в spark?
### Вопрос 14: Как равномерно распределить, если не получается ни по одному значению? 
### Вопрос 15:Что такое aitflow?
### Вопрос 16: Архитектура airflow?
### Вопрос 17: Что такое x-com?
### Вопрос 18: Что такое docker и отличие от виртуальной машины?
### Вопрос 19: Как устроен parquet?

---

## 💻 Практика

### Задача 1: Проверка изоморфности строк

**Описание:**

Определите, являются ли две строки `s` и `t` изоморфными. Две строки считаются изоморфными, если существует взаимно однозначное отображение символов строки s в строку t.

**Взаимно однозначное отображение означает:**
- Каждый символ из строки s может быть заменён на соответствующий символ из строки t
- Никакие два разных символа из s не могут отображаться в один символ t
- Каждый символ из t должен однозначно соответствовать символу из s

**Примеры:**
```
s = "egg", t = "add"     => True  (e→a, g→d, g→d)
s = "foo", t = "bar"     => False (o→a и o→r противоречие)
s = "paper", t = "title" => True  (p→t, a→i, e→l, r→e)
```

**Решение:**

```python
def isomorphic(s: str, t: str) -> bool:
    """
    Проверяет являются ли две строки изоморфными.
    
    Time: O(n)
    Space: O(m) где m = количество уникальных символов ASCII
    """
    if len(s) != len(t):
        return False
    
    # Отображение s -> t
    s_to_t = {}
    # Отображение t -> s (для проверки биекции)
    t_to_s = {}
    
    for i in range(len(s)):
        char_s = s[i]
        char_t = t[i]
        
        # Проверяем s -> t
        if char_s in s_to_t:
            if s_to_t[char_s] != char_t:
                return False
        else:
            s_to_t[char_s] = char_t
        
        # Проверяем t -> s
        if char_t in t_to_s:
            if t_to_s[char_t] != char_s:
                return False
        else:
            t_to_s[char_t] = char_s
    
    return True


# Тесты
print(isomorphic("egg", "add"))      # True
print(isomorphic("foo", "bar"))      # False
print(isomorphic("paper", "title"))  # True
print(isomorphic("badc", "baba"))    # False
```

---

### Задача 2: Максимальная зарплата по отделам

**Описание:**

Таблица `employees` содержит информацию о сотрудниках:
- `fio` (VARCHAR) - ФИО сотрудника
- `department` (VARCHAR) - отдел, в котором работает сотрдуник
- `salary` (INT) - зарплата в рублях

Вывести максимально оплачиваемого сотрудника в каждом отделе.

**Условия:**
1. Если несколько сотрудников с одинаковой максимальной зарплатой - вывести первого по фамилии
2. Вывести всех с одинаковой максимальной зарплатой

**Решение 1: Первый по фамилии**

```sql
SELECT fio
FROM (
    SELECT 
        fio, 
        department,
        salary,
        ROW_NUMBER() OVER (
            PARTITION BY department 
            ORDER BY salary DESC, fio
        ) as rn
    FROM employees
)
WHERE rn = 1;
```

**Решение 2: Все с максимальной зарплатой**

```sql
SELECT fio
FROM (
    SELECT 
        fio,
        department,
        salary,
        RANK() OVER (
            PARTITION BY department 
            ORDER BY salary DESC
        ) as rn
    FROM employees
) ranked
WHERE rn = 1;
```

**Решение 3: Альтернативный подход**

```sql
SELECT 
    e.fio,
    e.department,
    e.salary
FROM employees e
JOIN (
    SELECT department, MAX(salary) as max_salary
    FROM employees
    GROUP BY department
) max_sal ON e.department = max_sal.department AND e.salary = max_sal.max_salary
ORDER BY e.department, e.fio;
```

---

### Задача 3: Отличия оконных функций от агрегаций

**Агрегирующие функции:**
```sql
-- GROUP BY - возвращает одну строку на группу
SELECT 
    department,
    SUM(salary) as total_salary,
    COUNT(*) as emp_count
FROM employees
GROUP BY department;
```

**Оконные функции:**
```sql
-- OVER () - возвращает одну строку на каждого сотрудника
SELECT 
    fio,
    department,
    salary,
    SUM(salary) OVER (PARTITION BY department) as dept_total,
    COUNT(*) OVER (PARTITION BY department) as dept_count
FROM employees;
```

**Ключевые отличия:**
1. Оконные функции НЕ уменьшают количество строк
2. Каждой строке добавляется результат функции
3. Можно использовать ROWS/RANGE для более сложных вычислений

---

### Задача 4: Сумма нарастающим итогом

**Задача:**
Вывести сумму платежей нарастающим итогом (cumulative sum) по датам

```sql
SELECT 
    payment_date,
    amount,
    SUM(amount) OVER (
        ORDER BY payment_date 
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) as cumulative_sum
FROM payments
ORDER BY payment_date;

-- Результат:
-- 2024-01-01 | 100   | 100
-- 2024-01-02 | 200   | 300
-- 2024-01-03 | 150   | 450
-- 2024-01-04 | 250   | 700
```

---

### Задача 5: Ранжирующие оконные функции

```sql
SELECT 
    fio,
    salary,
    ROW_NUMBER() OVER (ORDER BY salary DESC) as row_num,
    RANK() OVER (ORDER BY salary DESC) as rank,
    DENSE_RANK() OVER (ORDER BY salary DESC) as dense_rank
FROM employees;

-- Результат:
-- Alice  | 5000 | 1 | 1 | 1
-- Bob    | 4000 | 2 | 2 | 2
-- Charlie| 4000 | 3 | 2 | 2  <- Dense rank не пропускает
-- David  | 3000 | 4 | 4 | 3
```

---

## 🔑 Ключевые концепции

### ROW_NUMBER() vs RANK() vs DENSE_RANK()
- `ROW_NUMBER()` - просто порядковый номер (1,2,3,4...)
- `RANK()` - с пробелами при дублях (1,2,2,4...)
- `DENSE_RANK()` - без пробелов (1,2,2,3...)

### Syntax оконных функций
```sql
window_function(...) OVER (
    [PARTITION BY col1, col2]
    [ORDER BY col3 [ASC|DESC]]
    [ROWS|RANGE [frame_start] AND [frame_end]]
)
```

---

[← Вернуться в README](../README.md)
