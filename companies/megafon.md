[← На главную](../README.md)

# 📱 Мегафон

Вопросы с собеседований в Мегафон.

**Стек:** SQL, Python, Complex Queries, ETL

---

## 💻 Практика

### Задача 1: Расчет общей стоимости ремонтных работ

**Описание:**

Рассчитайте общую стоимость ремонтных работ для офисных помещений. Определите помещения, требующие ремонта, на основе категории помещения и даты последнего ремонта.

**Правила ремонта:**
- Элитный класс: ремонт требуется каждые 3 года
- Стандартный класс: ремонт требуется каждые 2 года
- Эконом класс: ремонт требуется каждые 4 года

**Стоимость ремонта (за м²):**
- Элитный: 180 000 руб.
- Стандартный: 120 000 руб.
- Эконом: 75 000 руб.

**Дата отчета:** 2025-03-15

**Таблица offices:**
- office_id (int) — идентификатор помещения
- office_name (varchar) — название помещения (содержит категорию)
- area (decimal) — площадь помещения в квадратных метрах
- last_renovation (date) — дата последнего ремонта

**Примечание:** Категория помещения определяется из названия (office_name) и может быть в любом регистре. Помещение требует ремонта, если last_renovation строго раньше даты, рассчитанной как дата отчета минус период ремонта для категории.

**Требуемый результат:** Выведите общую стоимость ремонта всех помещений, требующих ремонта.

**Решение 1:**

```sql
select sum(sum_renovation) from
    (select 
    case 
    when office_name ilike 'элитный%'
    then 180000 * area
    when office_name ilike 'стандартный%'
    then 120000 * area
    when office_name ilike 'эконом%'
    then 75000 * area
    else 0 
    end as sum_renovation,
    area,last_renovation
    from offices
    where (office_name ilike 'элитный%' and last_renovation < '2025-03-15'::date - interval '3 years') 
    or (office_name ilike 'стандартный%' and last_renovation < '2025-03-15'::date - interval '2 years') 
    or (office_name ilike 'эконом%' and last_renovation < '2025-03-15'::date - interval '4 years'));

```

**Решение 2:**

```sql
SELECT SUM(sum_renovation) AS total_renovation_cost
FROM (
    SELECT
        office_id,
        office_name,
        area,
        last_renovation,
        CASE
            WHEN office_name ILIKE '%элитный%' AND 
                 last_renovation < '2025-03-15'::date - INTERVAL '3 years'
            THEN area * 180000
            
            WHEN office_name ILIKE '%стандартный%' AND 
                 last_renovation < '2025-03-15'::date - INTERVAL '2 years'
            THEN area * 120000
            
            WHEN office_name ILIKE '%эконом%' AND 
                 last_renovation < '2025-03-15'::date - INTERVAL '4 years'
            THEN area * 75000
            
            ELSE 0
        END AS sum_renovation
    FROM offices
    WHERE office_name ILIKE '%элитный%' OR 
          office_name ILIKE '%стандартный%' OR 
          office_name ILIKE '%эконом%'
) subquery
WHERE sum_renovation > 0;
```

**Тестовые данные:**

```sql
CREATE TABLE offices (
    office_id INT PRIMARY KEY,
    office_name VARCHAR(255),
    area DECIMAL(10, 2),
    last_renovation DATE
);

INSERT INTO offices (office_id, office_name, area, last_renovation) VALUES
(1, 'Элитный офис с панорамными окнами', 45.5, '2020-01-10'),
(2, 'элитный кабинет руководителя', 25.8, '2022-05-15'),
(3, 'ЭЛИТНЫЙ конференц-зал', 80.0, '2022-03-14'),
(4, 'Элитный переговорная', 35.2, '2022-03-15'),
(5, 'Стандартный офис открытого типа', 120.0, '2023-03-14'),
(6, 'стандартный рабочий кабинет', 60.5, '2023-03-15'),
(7, 'СТАНДАРТНЫЙ офисный блок', 95.0, '2021-06-20'),
(8, 'ЭКОНОМ помещение для хранения', 30.2, '2018-06-20'),
(9, 'эконом складское помещение', 150.0, '2021-03-14'),
(10, 'Эконом архив', 40.0, '2021-03-15'),
(11, 'Нестандартный офис', 50.0, '2010-01-01'),
(12, 'Элитный стандартный офис', 100.0, '2020-01-01');
```

---

### Задача 2: Обработка математических выражений в тексте

**Описание:**

Разработайте модуль, обрабатывающий текст, содержащий математические выражения. Вычислите значения всех выражений и округлите все числа до формата ±X.XX (вещественное число, округленное до ближайшей сотой).

**Правила:**
- Входной текст содержит произвольный текст, числа (положительные целые или вещественные) и математические операторы: +, −, *, /
- Все математические выражения имеют формат: `число<оператор>число` (без пробелов между числом и оператором)
- Числа должны быть преобразованы в формат X.XX 
- Структура и формат текста вне выражений должны оставаться неизменными
- Если строка не содержит выражений, вернуть её без изменений

**Примеры:**

```
Входные данные:  "Умножение 7*8 и деление 16/4"
Ожидаемый результат: "Умножение 56.00 и деление 4.00"

Входные данные:  "Сумма 10+5 равна 15"
Ожидаемый результат: "Сумма 15.00 равна 15.00"
```

**Решение на Python:**

```python
import re

def simplify(string: str) -> str:
    str_split = string.split(" ")
    arg1={}
    output_arg = {}
    for k,v in enumerate(str_split):
        if v[0].isNumber():
            arg1[k]=v
    for i,x in enumerate(arg1):
        if arg1[i].isConsist('/'):
            oper = arg1[i].split('/')
            output_arg[i]= cast(oper[0] as float)/cast(oper[1] as float)
        if arg1[i].isConsist('*'):
            oper = arg1[i].split('*')
            output_arg[i]= cast(oper[0] as float)*cast(oper[1] as float)  
        if arg1[i].isConsist('+'):
            oper = arg1[i].split('+')
            output_arg[i]= cast(oper[0] as float)+cast(oper[1] as float)
        if arg1[i].isConsist('-'):
            oper = arg1[i].split('-')
            output_arg[i]= cast(oper[0] as float)-cast(oper[1] as float)
    for k,v in enumerate(output_arg):
        str_split.replace(output_arg[k],k)
    str_split.concanate
    
# Для тестирования
text1 = "Умножение 7*8 и деление 16/4"
print(f"Вход: {text1}")
print(f"Выход: {simplify(text1)}")
print(f"Ожидается: Умножение 56.00 и деление 4.00")

```

---

[← На главную](../README.md)