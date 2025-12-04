# 📱 Мегафон

Вопросы с собеседований в Мегафон.

**Стек:** SQL, Python, Complex Queries, ETL

---

## 💻 Практика

### Задача 1: Расчет стоимости ремонтных работ

**Описание:**

Рассчитать общую стоимость ремонтных работ для офисных помещений. Необходимо определить помещения, требующие ремонта на основе категории и даты последнего ремонта.

**Правила ремонта:**
- Элитный класс: ремонт каждые 3 года
- Стандартный класс: ремонт каждые 2 года
- Эконом класс: ремонт каждые 4 года

**Стоимость (за м²):**
- Элитный: 180,000 руб.
- Стандартный: 120,000 руб.
- Эконом: 75,000 руб.

**Таблица offices:**
```sql
CREATE TABLE offices (
    office_id INT PRIMARY KEY,
    office_name VARCHAR(255),
    area DECIMAL(10, 2),
    last_renovation DATE
);
```

**Решение:**

```sql
SELECT SUM(sum_renovation) as total_renovation_cost
FROM (
    SELECT
        office_id,
        office_name,
        area,
        last_renovation,
        CASE
            WHEN office_name ILIKE '%элитный%' AND 
                 last_renovation < CURRENT_DATE - INTERVAL '3 years'
            THEN area * 180000
            
            WHEN office_name ILIKE '%стандартный%' AND 
                 last_renovation < CURRENT_DATE - INTERVAL '2 years'
            THEN area * 120000
            
            WHEN office_name ILIKE '%эконом%' AND 
                 last_renovation < CURRENT_DATE - INTERVAL '4 years'
            THEN area * 75000
            
            ELSE 0
        END as sum_renovation
    FROM offices
    WHERE office_name ILIKE '%элитный%' OR 
          office_name ILIKE '%стандартный%' OR 
          office_name ILIKE '%эконом%'
) subquery
WHERE sum_renovation > 0;
```

**Тестовые данные:**

```sql
INSERT INTO offices (office_id, office_name, area, last_renovation) VALUES
-- Элитный класс (ремонт < 3 лет = требует)
(1, 'Элитный офис', 45.5, '2020-01-10'),          -- 5 лет назад, требует
(2, 'элитный кабинет', 25.8, '2022-05-15'),      -- 2.8 года, НЕ требует
(3, 'ЭЛИТНЫЙ зал', 80.0, '2022-03-14'),          -- 3+ года, требует

-- Стандартный класс (ремонт < 2 лет = требует)
(5, 'Стандартный офис', 120.0, '2023-03-14'),    -- 2 года, требует
(6, 'стандартный кабинет', 60.5, '2023-03-15'), -- ровно 2 года, НЕ требует

-- Эконом класс (ремонт < 4 лет = требует)
(8, 'ЭКОНОМ помещение', 30.2, '2018-06-20'),     -- 6.7 лет, требует
(10, 'Эконом архив', 40.0, '2021-03-15');        -- ровно 4 года, НЕ требует
```

---

### Задача 2: Обработка математических выражений в тексте

**Описание:**

Обработать текст, найти математические выражения вида `число оператор число` и вычислить их результаты. Все числа округлить до формата ±X.X0 (до сотых).

**Правила:**
- Выражения вида: `7*8`, `16/4`
- Операторы: `+`, `-`, `*`, `/`
- Числа форматировать до XX.XX
- Структуру текста сохранить

**Примеры:**
```
Вход:  "Умножение 7*8 и деление 16/4"
Выход: "Умножение 56.00 и деление 4.00"

Вход:  "Сумма 10+5 равна 15"
Выход: "Сумма 15.00 равна 15.00"
```

**Решение на Python:**

```python
import re

def simplify(text: str) -> str:
    \"\"\"Обрабатывает математические выражения в тексте.\"\"\"
    
    # Регулярное выражение для математических выражений
    pattern = r'(\d+(?:\.\d+)?)\s*([+\-*/])\s*(\d+(?:\.\d+)?)'
    
    def evaluate_expression(match):
        num1 = float(match.group(1))
        operator = match.group(2)
        num2 = float(match.group(3))
        
        if operator == '+':
            result = num1 + num2
        elif operator == '-':
            result = num1 - num2
        elif operator == '*':
            result = num1 * num2
        elif operator == '/':
            result = num1 / num2 if num2 != 0 else 0
        
        # Форматируем до XX.XX
        return f'{result:.2f}'
    
    # Заменяем все выражения на результаты
    result = re.sub(pattern, evaluate_expression, text)
    
    # Форматируем обычные числа
    number_pattern = r'\b(\d+(?:\.\d+)?)\b'
    def format_number(match):
        num = float(match.group(1))
        return f'{num:.2f}'
    
    result = re.sub(number_pattern, format_number, result)
    
    return result


# Тесты
print(simplify("Умножение 7*8 и деление 16/4"))
# Выход: "Умножение 56.00 и деление 4.00"

print(simplify("Сумма 10+5 равна 15"))
# Выход: "Сумма 15.00 равна 15.00"
```

---

[← Вернуться в README](../README.md)
