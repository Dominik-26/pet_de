[← На главную](../README.md)

# ☁️ Иннотех Облако

Вопросы с собеседований в Иннотех Облако.

**Стек:** Python, Airflow, ETL/ELT, Spark, ClickHouse, PostgreSQL

---

## 💁‍♂️ Профессиональный опыт

### Вопрос 1: Упал даг, дальнейшие действия?

### Вопрос 2: Какие операторы в Airflow есть/использовал?

### Вопрос 3: С каким объёмом данных привык работать?

---

## 📖 Теория

### 🐍 Python

#### Вопрос 1: Какие типы данных есть в Python?

**Ответ:**

**Числовые:**
- `int` — целые числа (42, -10)
- `float` — числа с плавающей точкой (3.14, -0.5)
- `complex` — комплексные числа (2+3j)

**Текстовые:**
- `str` — строки ('hello', "world")

**Логические:**
- `bool` — True/False

**Последовательности:**
- `list` — изменяемые списки [1, 2, 3]
- `tuple` — неизменяемые кортежи (1, 2, 3)
- `range` — диапазоны range(10)

**Множества:**
- `set` — изменяемые множества {1, 2, 3}
- `frozenset` — неизменяемые множества

**Отображения:**
- `dict` — словари {'key': 'value'}

**Специальные:**
- `NoneType` — None (отсутствие значения)
- `bytes` — байтовые последовательности
- `bytearray` — изменяемые байтовые последовательности

---

#### Вопрос 2: На какие группы делятся типы данных в Python?

**Ответ:**

**По изменяемости:**

1. **Immutable (неизменяемые):**
   - int, float, complex, str, tuple, frozenset, bool, bytes
   - Нельзя изменить после создания

2. **Mutable (изменяемые):**
   - list, dict, set, bytearray
   - Можно изменять после создания

**По структуре:**

1. **Скалярные (простые):**
   - int, float, complex, bool, None

2. **Последовательности (sequences):**
   - str, list, tuple, range, bytes, bytearray

3. **Коллекции:**
   - set, frozenset, dict

**По назначению:**
- Числовые: int, float, complex
- Текстовые: str
- Контейнеры: list, tuple, dict, set

---

#### Вопрос 3: Что такое последовательности и какие они бывают?

**Ответ:**

**Последовательность (sequence)** — упорядоченная коллекция элементов с поддержкой индексации и срезов.

**Типы последовательностей:**

1. **Изменяемые (mutable):**
   - `list` — [1, 2, 3]
   - `bytearray` — изменяемые байты

2. **Неизменяемые (immutable):**
   - `str` — строки "hello"
   - `tuple` — кортежи (1, 2, 3)
   - `bytes` — байтовые последовательности b'hello'
   - `range` — диапазоны range(10)

**Общие операции:**
- Индексация: `seq[0]`
- Срезы: `seq[1:3]`
- Длина: `len(seq)`
- Итерация: `for item in seq`
- Проверка вхождения: `item in seq`
- Конкатенация: `seq1 + seq2`
- Повторение: `seq * 3`

---

#### Вопрос 4: Как устроен dict под капотом?

**Ответ:**

**Dict в Python реализован как хеш-таблица.**

**Структура:**

1. **Hash function**
   - Для каждого ключа вычисляется hash(key)
   - Хеш определяет позицию в массиве (индекс bucket'а)

2. **Hash table (массив buckets)**
   - Массив bucket'ов (контейнеров для пар ключ-значение)
   - Размер динамически изменяется при заполнении

3. **Collision resolution (разрешение коллизий)**
   - **Open addressing** — если bucket занят, ищем следующий свободный
   - Используется метод проб (probing)

**Пример работы:**

```python
d = {'name': 'Alice', 'age': 30}

# 1. Вычисляем hash('name') → например, 123456
# 2. Определяем bucket: 123456 % array_size → индекс 5
# 3. Сохраняем пару ('name', 'Alice') в bucket[5]
# 4. При поиске: hash('name') → bucket[5] → 'Alice'
```

**Особенности:**

- **O(1)** средняя сложность для get/set/delete
- **Требования к ключам:** должны быть hashable (immutable)
- **Память:** использует больше памяти для быстрого доступа
- **Порядок:** с Python 3.7+ сохраняется порядок вставки

**Resize (изменение размера):**
- При заполнении ~2/3 массив увеличивается в 2 раза
- Все элементы перехешируются (rehashing)

---

#### Вопрос 5: Как Python работает с памятью?

**Ответ:**

**Python использует автоматическое управление памятью:**

**1. Heap Memory (куча)**
- Все объекты Python размещаются в куче
- Управляется интерпретатором Python

**2. Reference Counting (подсчёт ссылок)**
```python
a = [1, 2, 3]  # refcount = 1
b = a          # refcount = 2
del a          # refcount = 1
del b          # refcount = 0 → объект удаляется
```

**3. Garbage Collection (сборка мусора)**
- **Cyclic GC** — обнаруживает циклические ссылки
```python
a = []
b = [a]
a.append(b)  # циклическая ссылка
# Reference counting не очистит
# Garbage Collector обнаружит и удалит
```

**4. Memory Pools**
- **Small objects (<512 bytes)** — выделяются из пулов (быстро)
- **Large objects** — прямо из heap'а (медленнее)

**5. Object interning**
- **Малые числа (-5 до 256)** — кешируются
- **Короткие строки** — могут кешироваться
```python
a = 10
b = 10
a is b  # True (один объект)

a = 1000
b = 1000
a is b  # False (разные объекты)
```

**Инструменты:**
- `sys.getrefcount(obj)` — количество ссылок
- `gc.collect()` — принудительная сборка мусора
- `gc.get_count()` — статистика сборщика

---

#### Вопрос 6: Что такое GIL? Зачем он нужен?

**Ответ:**

**GIL (Global Interpreter Lock)** — глобальная блокировка интерпретатора, которая позволяет только одному потоку выполнять байт-код Python одновременно.

**Зачем нужен:**

1. **Защита reference counting**
   - Подсчёт ссылок не потокобезопасен
   - GIL защищает от race conditions

2. **Упрощение реализации**
   - Не нужна сложная синхронизация для каждого объекта
   - CPython проще и быстрее для однопоточных программ

**Последствия:**

**Плохо:**
- ❌ Многопоточность не даёт параллелизма для CPU-bound задач
- ❌ Один поток блокирует другие
```python
# Два потока НЕ выполняются параллельно
import threading

def cpu_task():
    sum([i**2 for i in range(10000000)])

t1 = threading.Thread(target=cpu_task)
t2 = threading.Thread(target=cpu_task)
# Выполняются по очереди, не быстрее одного потока
```

**Хорошо:**
- ✅ I/O-bound задачи работают нормально (чтение файлов, сеть)
- ✅ GIL освобождается во время I/O операций

**Решения:**

1. **multiprocessing** — отдельные процессы (нет GIL)
2. **asyncio** — асинхронность (один поток, но эффективно)
3. **C extensions** — могут освобождать GIL
4. **Alternative Python** — PyPy, Jython (без GIL)

---

#### Вопрос 7: Что такое итерируемый объект и как его создать?

**Ответ:**

**Итерируемый объект (iterable)** — объект, который можно обойти в цикле (поддерживает протокол итерации).

**Требование:**
- Должен иметь метод `__iter__()`, возвращающий итератор
- Или метод `__getitem__()` с индексацией от 0

**Встроенные итерируемые:**
- list, tuple, str, dict, set, range, file

**Создание своего итерируемого:**

**Способ 1: Через `__iter__()` и `__next__()`**

```python
class Counter:
    def __init__(self, max_val):
        self.max_val = max_val
        self.current = 0
    
    def __iter__(self):
        return self  # сам себе итератор
    
    def __next__(self):
        if self.current >= self.max_val:
            raise StopIteration
        self.current += 1
        return self.current

# Использование
for num in Counter(5):
    print(num)  # 1, 2, 3, 4, 5
```

**Способ 2: Через генератор**

```python
def counter(max_val):
    current = 0
    while current < max_val:
        current += 1
        yield current

for num in counter(5):
    print(num)  # 1, 2, 3, 4, 5
```

**Способ 3: Через `__getitem__`**

```python
class MyList:
    def __init__(self, data):
        self.data = data
    
    def __getitem__(self, index):
        return self.data[index]

my_list = MyList([10, 20, 30])
for item in my_list:
    print(item)  # 10, 20, 30
```

**Разница:**
- **Iterable** — можно обойти (`__iter__`)
- **Iterator** — можно получить следующий элемент (`__next__`)

---

### 🌊 Airflow

#### Вопрос 1: Из чего архитектурно состоит Airflow?

**Ответ:**

**Основные компоненты:**

1. **Web Server**
   - UI интерфейс для управления и мониторинга
   - Flask приложение
   - Порт 8080 (по умолчанию)

2. **Scheduler**
   - Планировщик задач
   - Мониторит DAG файлы
   - Создаёт DagRuns и TaskInstances
   - Отправляет задачи на выполнение

3. **Executor**
   - Механизм выполнения задач
   - Типы: Sequential, Local, Celery, Kubernetes
   - Управляет workers'ами

4. **Workers**
   - Процессы, выполняющие задачи
   - Получают задачи от Scheduler через Executor
   - Могут быть на отдельных машинах

5. **Metadata Database**
   - Хранит состояние DAG'ов и задач
   - PostgreSQL, MySQL (для продакшена)
   - SQLite (только для тестов)

6. **DAG Directory**
   - Папка с Python файлами DAG'ов
   - Scheduler сканирует каждые N секунд

**Архитектура:**

```
┌─────────────┐      ┌─────────────┐
│  Web Server │      │  Scheduler  │
└──────┬──────┘      └──────┬──────┘
       │                    │
       └────────┬───────────┘
                │
         ┌──────▼──────┐
         │  Metadata   │
         │  Database   │
         └──────┬──────┘
                │
         ┌──────▼──────┐
         │  Executor   │
         └──────┬──────┘
                │
    ┌───────────┼───────────┐
    │           │           │
┌───▼───┐   ┌───▼───┐   ┌───▼───┐
│Worker1│   │Worker2│   │Worker3│
└───────┘   └───────┘   └───────┘
```

---

#### Вопрос 2: Что такое Airflow и зачем он нужен?

**Ответ:**

**Apache Airflow** — платформа для оркестрации и мониторинга workflow'ов (рабочих процессов), написанная на Python.

**Зачем нужен:**

1. **Оркестрация ETL/ELT pipeline'ов**
   - Управление последовательностью задач
   - Зависимости между задачами
   - Расписание запусков (cron)

2. **Мониторинг и алертинг**
   - Отслеживание состояния задач
   - Уведомления при падении
   - Логи выполнения

3. **Retry логика**
   - Автоматические повторы при сбоях
   - Настраиваемые интервалы

4. **Backfill**
   - Запуск задач за прошлые периоды
   - Исторические данные

5. **Масштабируемость**
   - Распределённое выполнение
   - Параллельный запуск задач

**Основные концепции:**

- **DAG (Directed Acyclic Graph)** — граф задач без циклов
- **Task** — единица работы (Python функция, SQL запрос, bash команда)
- **Operator** — шаблон для создания задач
- **Sensor** — ожидание события/условия
- **XCom** — обмен данными между задачами

**Пример использования:**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def extract():
    # Извлечение данных
    pass

def transform():
    # Трансформация
    pass

def load():
    # Загрузка
    pass

with DAG('etl_pipeline', start_date=datetime(2024, 1, 1), schedule='@daily') as dag:
    t1 = PythonOperator(task_id='extract', python_callable=extract)
    t2 = PythonOperator(task_id='transform', python_callable=transform)
    t3 = PythonOperator(task_id='load', python_callable=load)
    
    t1 >> t2 >> t3  # зависимости
```

---

### 🔄 ETL/ELT

#### Вопрос 1: Какая разница между ETL и ELT? Когда использовать каждый подход?

**Ответ:**

**ETL (Extract, Transform, Load):**
- **Extract** → данные извлекаются из источников
- **Transform** → трансформация ПЕРЕД загрузкой (во внешней системе)
- **Load** → загрузка готовых данных в хранилище

**ELT (Extract, Load, Transform):**
- **Extract** → данные извлекаются из источников
- **Load** → загрузка сырых данных в хранилище
- **Transform** → трансформация ВНУТРИ хранилища (SQL, Spark)

**Сравнение:**

| Аспект | ETL | ELT |
|--------|-----|-----|
| **Трансформация** | Вне хранилища | Внутри хранилища |
| **Инфраструктура** | Нужен ETL сервер | Используется мощность DWH |
| **Скорость загрузки** | Медленнее | Быстрее (сырые данные) |
| **Гибкость** | Меньше | Больше (данные уже в DWH) |
| **Стоимость** | Нужны ресурсы для ETL | Используются ресурсы DWH |
| **Исторические данные** | Сложнее пересчитать | Легко пересчитать |

**Когда использовать ETL:**
- Старые DWH с ограниченными ресурсами
- Сложная бизнес-логика (лучше на Python/Java)
- Чистка данных перед загрузкой
- Compliance/Security требования (маскировка данных)
- Маленькие датасеты

**Когда использовать ELT:**
- Современные облачные DWH (Snowflake, BigQuery, Redshift)
- Большие объёмы данных
- Нужна гибкость в трансформациях
- Data Lake архитектура
- Хотим сохранить raw данные для аудита

**Пример:**

**ETL:**
```
Source DB → Airflow/Python → Преобразование → DWH
(трансформация на Airflow worker)
```

**ELT:**
```
Source DB → Загрузка сырых данных → DWH → SQL трансформация
(трансформация в Snowflake/BigQuery)
```

---

#### Вопрос 2: Какая инфраструктурная разница между ETL и ELT?

**Ответ:**

**ETL инфраструктура:**

```
┌────────────┐     ┌─────────────────┐     ┌──────────┐
│  Sources   │ →   │  ETL Server     │ →   │   DWH    │
│ (PostgreSQL│     │  (Airflow +     │     │(Готовые  │
│  MySQL)    │     │   Python/Spark) │     │ данные)  │
└────────────┘     │  - Extract      │     └──────────┘
                   │  - Transform    │
                   │  - Load         │
                   └─────────────────┘
```

**Требования:**
- Мощный ETL сервер (CPU, RAM для трансформаций)
- Дополнительная инфраструктура (Airflow workers)
- Промежуточное хранилище (staging area)
- Больше сетевого трафика (extract → transform → load)

**ELT инфраструктура:**

```
┌────────────┐     ┌──────────────────────────┐
│  Sources   │ →   │       DWH                │
│ (PostgreSQL│     │  (Snowflake/BigQuery)    │
│  MySQL)    │     │                          │
└────────────┘     │  Stage: Raw данные       │
                   │  ↓                        │
                   │  Transform: SQL/dbt      │
                   │  ↓                        │
                   │  Target: Готовые данные  │
                   └──────────────────────────┘
```

**Требования:**
- Лёгкий orchestrator (только Extract + Load)
- Мощное DWH (делает всю трансформацию)
- Меньше промежуточных серверов
- Меньше сетевого трафика (сырые данные сразу в DWH)

**Ключевые отличия:**

| Компонент | ETL | ELT |
|-----------|-----|-----|
| **ETL Server** | Мощный (трансформации) | Лёгкий (только копирование) |
| **DWH** | Меньше ресурсов | Мощный (трансформации) |
| **Staging area** | Обязательна | Внутри DWH |
| **Network** | Больше передач данных | Меньше передач |
| **Масштабирование** | Горизонтальное (больше workers) | Вертикальное (больше DWH ресурсов) |

**Пример:**

**ETL:**
- Airflow на 10 worker'ах (каждый 8 CPU, 32GB RAM)
- DWH: PostgreSQL (4 CPU, 16GB RAM)

**ELT:**
- Airflow на 2 worker'ах (простое копирование)
- DWH: Snowflake Large (64 CPU, 256GB RAM)

---

### 📊 SQL и Базы Данных

#### Вопрос 1: Что такое View и для чего она нужна?

**Ответ:**

**View (представление)** — виртуальная таблица, созданная на основе SQL запроса. Не хранит данные физически, только запрос.

**Синтаксис:**
```sql
CREATE VIEW view_name AS
SELECT column1, column2
FROM table_name
WHERE condition;
```

**Зачем нужна:**

1. **Упрощение запросов**
```sql
-- Вместо сложного JOIN'а каждый раз
CREATE VIEW active_users AS
SELECT u.id, u.name, o.total_orders
FROM users u
JOIN orders o ON u.id = o.user_id
WHERE u.status = 'active';

-- Используем просто
SELECT * FROM active_users;
```

2. **Безопасность и ограничение доступа**
```sql
-- Скрыть конфиденциальные колонки
CREATE VIEW public_users AS
SELECT id, name, email
FROM users;  -- без паролей, кредиток
```

3. **Абстракция схемы**
```sql
-- Если таблица изменится, view остаётся прежним
-- Приложения продолжают работать
```

4. **Переиспользование логики**
```sql
-- Одна бизнес-логика в view
-- Используется в разных запросах
```

**Особенности:**
- ❌ Не хранит данные (каждый раз выполняет запрос)
- ✅ Всегда актуальные данные
- ❌ Может быть медленным для сложных запросов
- ✅ Занимает минимум места (только определение)

**Пример:**
```sql
CREATE VIEW sales_summary AS
SELECT 
    product_id,
    SUM(quantity) as total_sold,
    SUM(amount) as total_revenue
FROM orders
WHERE order_date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY product_id;

-- Использование
SELECT * FROM sales_summary WHERE total_revenue > 10000;
```

---

#### Вопрос 2: Когда стоит использовать materialized view, в чём её преимущество?

**Ответ:**

**Materialized View (материализованное представление)** — физически сохраняет результат запроса на диске.

**Отличие от обычной View:**

| Аспект | View | Materialized View |
|--------|------|-------------------|
| **Хранение** | Не хранит данные | Хранит результат |
| **Скорость** | Медленно (запрос каждый раз) | Быстро (данные готовы) |
| **Актуальность** | Всегда актуальна | Нужен REFRESH |
| **Место** | Минимум | Занимает место |

**Синтаксис:**
```sql
-- Создание
CREATE MATERIALIZED VIEW mv_sales_summary AS
SELECT 
    product_id,
    SUM(quantity) as total_sold,
    SUM(amount) as total_revenue
FROM orders
GROUP BY product_id;

-- Обновление данных
REFRESH MATERIALIZED VIEW mv_sales_summary;
```

**Когда использовать:**

1. **Сложные и медленные запросы**
```sql
-- Запрос занимает 5 минут
-- Вместо выполнения каждый раз
-- Сохраняем результат в MV
CREATE MATERIALIZED VIEW complex_report AS
SELECT ... (сложный запрос с JOIN'ами)
```

2. **Часто читаемые данные**
```sql
-- Дашборд обращается 1000 раз/час
-- MV вычисляется 1 раз, читается 1000 раз
```

3. **Агрегации больших таблиц**
```sql
CREATE MATERIALIZED VIEW daily_stats AS
SELECT 
    DATE(created_at) as date,
    COUNT(*) as orders_count,
    SUM(amount) as revenue
FROM orders  -- 100M строк
GROUP BY DATE(created_at);
-- Агрегация 1 раз, чтение быстрое
```

4. **Pre-join таблиц**
```sql
-- Вместо JOIN при каждом запросе
CREATE MATERIALIZED VIEW user_orders AS
SELECT u.*, o.order_count, o.total_spent
FROM users u
LEFT JOIN (
    SELECT user_id, COUNT(*) as order_count, SUM(amount) as total_spent
    FROM orders GROUP BY user_id
) o ON u.id = o.user_id;
```

**Преимущества:**
- ✅ **Быстрый доступ** — данные готовы
- ✅ **Снижение нагрузки** — не нужно каждый раз вычислять
- ✅ **Индексы** — можно создавать индексы на MV

**Недостатки:**
- ❌ **Занимает место** — дубликация данных
- ❌ **Неактуальность** — данные устаревают до REFRESH
- ❌ **Время REFRESH** — может быть долгим

**Стратегии обновления:**
```sql
-- Ручное обновление
REFRESH MATERIALIZED VIEW mv_name;

-- По расписанию (через Airflow/cron)
-- Каждый час:
REFRESH MATERIALIZED VIEW mv_sales_summary;

-- Инкрементальное (PostgreSQL 9.4+)
REFRESH MATERIALIZED VIEW CONCURRENTLY mv_name;
-- Не блокирует чтение
```

---

#### Вопрос 3: Что такое CTE?

**Ответ:**

**CTE (Common Table Expression)** — временный именованный результат запроса, используемый в основном запросе. Создаётся с помощью `WITH`.

**Синтаксис:**
```sql
WITH cte_name AS (
    SELECT ...
)
SELECT * FROM cte_name;
```

**Зачем нужны:**

1. **Читаемость и структурирование**
```sql
-- Вместо вложенных подзапросов
WITH active_users AS (
    SELECT id, name FROM users WHERE status = 'active'
),
recent_orders AS (
    SELECT user_id, COUNT(*) as order_count
    FROM orders
    WHERE created_at > CURRENT_DATE - 30
    GROUP BY user_id
)
SELECT u.name, r.order_count
FROM active_users u
JOIN recent_orders r ON u.id = r.user_id;
```

2. **Переиспользование результата**
```sql
WITH monthly_sales AS (
    SELECT product_id, SUM(amount) as total
    FROM orders
    WHERE DATE_TRUNC('month', created_at) = '2024-01-01'
    GROUP BY product_id
)
SELECT 
    (SELECT SUM(total) FROM monthly_sales) as total_revenue,
    (SELECT AVG(total) FROM monthly_sales) as avg_revenue,
    *
FROM monthly_sales;
-- monthly_sales вычисляется один раз
```

3. **Рекурсивные запросы**
```sql
-- Пример: иерархия сотрудников
WITH RECURSIVE employee_hierarchy AS (
    -- Базовый случай: топ менеджер
    SELECT id, name, manager_id, 1 as level
    FROM employees
    WHERE manager_id IS NULL
    
    UNION ALL
    
    -- Рекурсия: подчинённые
    SELECT e.id, e.name, e.manager_id, eh.level + 1
    FROM employees e
    JOIN employee_hierarchy eh ON e.manager_id = eh.id
)
SELECT * FROM employee_hierarchy;
```

**Типы CTE:**

**1. Обычный CTE:**
```sql
WITH cte AS (SELECT ...)
SELECT * FROM cte;
```

**2. Множественный CTE:**
```sql
WITH 
    cte1 AS (SELECT ...),
    cte2 AS (SELECT ...),
    cte3 AS (SELECT ...)
SELECT * FROM cte1 JOIN cte2 ...;
```

**3. Рекурсивный CTE:**
```sql
WITH RECURSIVE cte AS (
    -- Базовый запрос
    UNION ALL
    -- Рекурсивный запрос
)
SELECT * FROM cte;
```

**Преимущества:**
- ✅ Улучшает читаемость
- ✅ Позволяет переиспользовать подзапросы
- ✅ Упрощает отладку (можно тестировать CTE отдельно)
- ✅ Поддерживает рекурсию

**Отличие от подзапросов:**
```sql
-- Подзапрос (может вычисляться несколько раз)
SELECT *
FROM (SELECT id, name FROM users WHERE active = true) u
WHERE u.id IN (SELECT user_id FROM orders);

-- CTE (вычисляется один раз)
WITH active_users AS (
    SELECT id, name FROM users WHERE active = true
)
SELECT * FROM active_users
WHERE id IN (SELECT user_id FROM orders);
```

**Отличие от VIEW:**
- CTE существует только в рамках одного запроса
- VIEW сохраняется в БД

---

### ⚡ Spark

#### Вопрос 1: Что такое batch в Spark? Как понять сколько батчей будет при укладке данных?

**Ответ:**

**Batch (батч)** в Spark — порция данных, обрабатываемая за одну итерацию.

**Контексты использования:**

**1. Spark Streaming (Structured Streaming):**
```python
# Batch interval — интервал обработки микро-батчей
spark.readStream \
    .format("kafka") \
    .option("subscribe", "topic") \
    .load() \
    .writeStream \
    .trigger(processingTime='10 seconds')  # батч каждые 10 секунд
```

**2. DataFrame операции (batch size при записи):**
```python
# Batch size при записи в БД
df.write \
    .format("jdbc") \
    .option("batchsize", 10000) \  # 10К строк на batch
    .save()
```

**Как понять сколько батчей:**

**При записи в БД:**
```python
total_rows = df.count()  # например, 100,000
batch_size = 10000

num_batches = math.ceil(total_rows / batch_size)
# 100,000 / 10,000 = 10 батчей
```

**При Structured Streaming:**
```python
# Зависит от:
# 1. Processing time trigger
# 2. Скорости поступления данных
# 3. Скорости обработки

# Пример:
# - Данные поступают 1000 событий/сек
# - Trigger: каждые 10 секунд
# - Batch size = 1000 * 10 = 10,000 событий

# Количество батчей = время работы / trigger interval
# Если стрим работает 1 час:
# 3600 секунд / 10 секунд = 360 батчей
```

**При чтении файлов:**
```python
# Зависит от:
# 1. Размера файлов
# 2. spark.sql.files.maxPartitionBytes (default: 128MB)

# Пример:
# - Файл 1GB
# - maxPartitionBytes = 128MB
# - Количество партиций (батчей) = 1024MB / 128MB = 8
```

**Оптимизация batch size:**

```python
# Слишком маленький batch (много overhead)
df.write.option("batchsize", 100)  # плохо

# Оптимальный batch
df.write.option("batchsize", 10000)  # хорошо

# Слишком большой batch (память переполняется)
df.write.option("batchsize", 1000000)  # плохо
```

**Мониторинг:**
```python
# В Spark UI:
# - Streaming tab показывает batch duration
# - Jobs tab показывает количество jobs (~ батчи)
```

---

#### Вопрос 2: Какая архитектура Spark?

**Ответ:**

**Компоненты архитектуры Spark:**

1. **Driver**
   - Главный процесс приложения
   - Содержит SparkContext/SparkSession
   - Планирует задачи (DAG)
   - Координирует executors

2. **Executors**
   - Worker процессы на узлах кластера
   - Выполняют задачи (tasks)
   - Хранят данные в памяти (кеш)
   - Отправляют результаты Driver'у

3. **Cluster Manager**
   - Управляет ресурсами кластера
   - Типы: YARN, Kubernetes, Mesos, Standalone
   - Выделяет ресурсы для executors

4. **SparkContext / SparkSession**
   - Точка входа в Spark приложение
   - Соединение с кластером
   - Создаёт RDD/DataFrame

**Иерархия выполнения:**

```
Application (весь Spark job)
    ↓
Jobs (создаются на каждый action: collect, count, save)
    ↓
Stages (разделяются по shuffle boundaries)
    ↓
Tasks (параллельные единицы работы на partition'ах)
```

**Архитектурная схема:**

```
┌──────────────────────────────────┐
│         Driver Program           │
│  ┌────────────────────────────┐  │
│  │   SparkContext/Session     │  │
│  └────────────┬───────────────┘  │
└───────────────┼──────────────────┘
                │
        ┌───────▼───────┐
        │Cluster Manager│
        │ (YARN/K8s)    │
        └───────┬───────┘
                │
    ┌───────────┼───────────┐
    │           │           │
┌───▼────┐  ┌───▼────┐  ┌───▼────┐
│Executor│  │Executor│  │Executor│
│ Node 1 │  │ Node 2 │  │ Node 3 │
│ Tasks  │  │ Tasks  │  │ Tasks  │
│ Cache  │  │ Cache  │  │ Cache  │
└────────┘  └────────┘  └────────┘
```

**Поток выполнения:**

1. Driver создаёт логический план (DAG)
2. Cluster Manager выделяет executors
3. Driver распределяет tasks по executors
4. Executors выполняют tasks параллельно
5. Результаты отправляются Driver'у

---

#### Вопрос 3: Что такое shuffle?

**Ответ:**

**Shuffle** — перераспределение данных между узлами кластера при операциях, требующих группировки данных по ключу.

**Когда происходит shuffle:**

```python
# Операции с shuffle
df.groupBy('dept').count()      # группировка
df.join(df2, 'id')              # джойн
df.distinct()                   # уникальные значения
df.orderBy('salary')            # сортировка
df.repartition(10)              # изменение партиций
df.withColumn('rank', rank().over())  # window функции
```

**Как работает shuffle:**

```
До shuffle (данные распределены случайно):
Partition 0: [dept=IT, dept=HR, dept=IT]
Partition 1: [dept=HR, dept=IT, dept=HR]
Partition 2: [dept=IT, dept=HR, dept=IT]

После groupBy('dept') — shuffle:
Partition 0: [все dept=IT записи]
Partition 1: [все dept=HR записи]

(данные перегруппированы по ключу)
```

**Почему shuffle медленный:**

1. **Disk I/O** — промежуточные данные пишутся на диск
2. **Network I/O** — данные передаются по сети между узлами
3. **Serialization/Deserialization** — сериализация для передачи
4. **Spill to disk** — если не хватает памяти

**Фазы shuffle:**

1. **Shuffle Write** — каждая задача пишет данные на диск
2. **Shuffle Read** — следующие задачи читают данные

**Оптимизация shuffle:**

```python
# 1. Broadcast маленьких таблиц (избегаем shuffle)
from pyspark.sql.functions import broadcast
df1.join(broadcast(small_df), 'id')

# 2. Кеширование перед shuffle
df.cache()
result = df.groupBy('dept').count()

# 3. Использование repartition для равномерности
df.repartition(100, 'dept').groupBy('dept').count()

# 4. Coalesce вместо repartition (без shuffle)
df.coalesce(5)  # только уменьшение партиций

# 5. Фильтрация ПЕРЕД shuffle
df.filter(df['active'] == true).groupBy('dept').count()
```

**Мониторинг shuffle:**
- В Spark UI → Stages
- Shuffle Read/Write размеры
- Spill (Memory) / Spill (Disk)

---

#### Вопрос 4: Почему одни операции вызывают shuffle, а другие нет?

**Ответ:**

**Операции делятся на два типа:**

**1. Narrow transformations (узкие) — БЕЗ shuffle:**
- Каждый input partition влияет только на один output partition
- Данные не перемещаются между узлами

```python
# Narrow (без shuffle)
df.filter(df['age'] > 30)     # фильтрация на месте
df.select('name', 'age')      # выбор колонок
df.map(lambda x: x * 2)       # преобразование
df.withColumn('new', col * 2) # добавление колонки
df.union(df2)                 # объединение
```

**2. Wide transformations (широкие) — С shuffle:**
- Input partitions влияют на несколько output partitions
- Данные перемешиваются между узлами

```python
# Wide (с shuffle)
df.groupBy('dept').count()           # группировка
df.join(df2, 'id')                   # джойн
df.distinct()                        # уникальность
df.orderBy('salary')                 # сортировка
df.repartition(10)                   # изменение партиций
df.withColumn('rank', rank().over()) # window функции
```

**Почему так:**

**Narrow — данные локальны:**
```
Partition 0: [A, B, C]  →  filter(x > 10)  →  Partition 0: [B, C]
     ↓                                              ↓
Executor 1                                     Executor 1
(нет сетевой передачи)
```

**Wide — нужна перегруппировка:**
```
Partition 0: [dept=IT, dept=IT]     ┐
Partition 1: [dept=IT, dept=HR]     │  groupBy('dept')
Partition 2: [dept=HR, dept=HR]     ┘
                                         ↓ SHUFFLE (по сети)
Partition 0: [все IT записи]
Partition 1: [все HR записи]
```

**Визуализация в DAG:**
```python
# Narrow operations - в одной Stage
df.filter().select().withColumn()  # Stage 1

# Wide operation - новая Stage
.groupBy().count()                 # Stage 2 (shuffle boundary)

# Narrow operations продолжаются
.filter().select()                 # Stage 2 (продолжение)
```

**Правило:**
- **Narrow** — данные остаются на том же executor'е (быстро)
- **Wide** — данные перемещаются между executor'ами (медленно)

---

### 🔍 Индексы

#### Вопрос 1: Что такое индекс? Какие они бывают?

**Ответ:**

**Индекс** — структура данных, ускоряющая поиск в таблице за счёт дополнительных данных.

**Аналогия:** Как алфавитный указатель в конце книги — быстро найти страницу по ключевому слову.

**Основные типы:**

**1. B-Tree (Balanced Tree) — самый популярный**
- Сбалансированное дерево
- Операции: `=`, `<`, `>`, `<=`, `>=`, `BETWEEN`, `IN`
- Использование: большинство индексов по умолчанию

**2. Hash**
- Хеш-таблица
- Операции: только `=` (равенство)
- Быстрее B-Tree для точного поиска
- Не поддерживает диапазоны

**3. GIN (Generalized Inverted Index)**
- Инвертированный индекс
- Для составных типов: массивы, JSON, full-text search
- Операции: `@>`, `&&`, `@@` (contains)

**4. GiST (Generalized Search Tree)**
- Обобщённое дерево поиска
- Для геоданных, полнотекстового поиска
- Операции: `&&`, `@>`, `<<`, `>>` (пересечение, содержит)

**5. BRIN (Block Range Index)**
- Индекс диапазонов блоков
- Для больших таблиц с сортированными данными
- Занимает мало места
- Медленнее B-Tree, но компактнее

**6. Partial Index (частичный)**
- Индекс только для части таблицы
```sql
CREATE INDEX idx_active_users ON users(name) WHERE status = 'active';
```

**7. Covering Index (покрывающий)**
- Содержит все нужные колонки
- Не требует обращения к таблице
```sql
CREATE INDEX idx_covering ON orders(user_id, product_id, amount);
```

**8. Composite Index (составной)**
- Индекс по нескольким колонкам
```sql
CREATE INDEX idx_composite ON users(country, city, age);
```

**Преимущества индексов:**
- ✅ Ускоряют поиск (SELECT, WHERE, JOIN)
- ✅ Ускоряют сортировку (ORDER BY)
- ✅ Ускоряют уникальность (UNIQUE constraint)

**Недостатки:**
- ❌ Замедляют INSERT/UPDATE/DELETE
- ❌ Занимают место на диске
- ❌ Требуют обслуживания (VACUUM, REINDEX)

---

#### Вопрос 2: Чем отличаются кластеризованные индексы от обычных?

**Ответ:**

**Clustered Index (кластеризованный):**
- Определяет физический порядок строк в таблице
- **Таблица сама IS индекс**
- Может быть только ОДИН на таблицу

**Non-Clustered Index (некластеризованный):**
- Отдельная структура с указателями на строки
- Не меняет физический порядок данных
- Может быть МНОГО на таблице

**Визуальное отличие:**

**Clustered (таблица отсортирована):**
```
Таблица на диске:
[1, Alice, 25]  ← id=1
[2, Bob, 30]    ← id=2
[3, Carol, 22]  ← id=3
[4, Dave, 28]   ← id=4

Clustered Index по id:
[1] → строка на диске
[2] → строка на диске
[3] → строка на диске
(индекс == таблица)
```

**Non-Clustered (отдельная структура):**
```
Таблица на диске (несортированная):
[Bob, 30, id=2]    ← rowid 0x1A
[Alice, 25, id=1]  ← rowid 0x1B
[Dave, 28, id=4]   ← rowid 0x1C
[Carol, 22, id=3]  ← rowid 0x1D

Index по id (отдельно):
[1] → 0x1B → [Alice, 25, id=1]
[2] → 0x1A → [Bob, 30, id=2]
[3] → 0x1D → [Carol, 22, id=3]
[4] → 0x1C → [Dave, 28, id=4]
```

**Сравнение:**

| Аспект | Clustered | Non-Clustered |
|--------|-----------|---------------|
| **Количество** | 1 на таблицу | Много |
| **Физический порядок** | Определяет | Не влияет |
| **Скорость поиска** | Быстрее (прямой доступ) | Медленнее (через указатель) |
| **Скорость range** | Очень быстро | Медленнее |
| **Скорость INSERT** | Медленнее (нужна сортировка) | Быстрее |
| **Место** | Нет доп. места | Занимает место |

**В PostgreSQL:**
- Нет настоящих clustered индексов
- Есть `CLUSTER` команда (физическая пересортировка, но не постоянная)
```sql
CLUSTER users USING idx_user_id;
-- Таблица пересортируется по индексу
-- Но новые INSERT'ы могут нарушить порядок
```

**Когда использовать Clustered:**
- На колонке, по которой часто ищут диапазоны (range queries)
- Обычно PRIMARY KEY
- Для колонок с последовательными значениями (id, timestamp)

**Когда использовать Non-Clustered:**
- Для дополнительных колонок поиска
- Для колонок в WHERE, JOIN, ORDER BY

---

#### Вопрос 3: Сколько типов индексов есть в ClickHouse и какие они?

**Ответ:**

В ClickHouse есть несколько типов индексов:

**1. Primary Key (первичный ключ)**
- Определяет порядок сортировки данных
- Не гарантирует уникальность (!!)
- Автоматически используется для фильтрации

```sql
CREATE TABLE users (
    id UInt64,
    name String,
    created_at DateTime
) ENGINE = MergeTree()
PRIMARY KEY (id);
```

**2. Sparse Index (разреженный индекс)**
- По умолчанию для MergeTree
- Индексирует каждые N строк (не каждую)
- Занимает мало места

**3. Skip Indexes (пропускающие индексы)**
- Дополнительные индексы для оптимизации
- Типы:
  - **minmax** — диапазоны min/max значений
  - **set** — множество уникальных значений
  - **ngrambf_v1** — n-gram bloom filter (для строк)
  - **tokenbf_v1** — token bloom filter (для full-text)
  - **bloom_filter** — bloom filter для точного поиска

```sql
CREATE TABLE events (
    user_id UInt64,
    event_type String,
    timestamp DateTime
) ENGINE = MergeTree()
PRIMARY KEY (user_id, timestamp)
ORDER BY (user_id, timestamp);

-- Skip index
ALTER TABLE events 
ADD INDEX idx_event_type event_type TYPE set(100) GRANULARITY 4;
```

**4. Projection Indexes (проекции)**
- Сохраняют данные в другом порядке сортировки
- Как материализованная копия с другим ORDER BY

```sql
ALTER TABLE events 
ADD PROJECTION proj_by_event (
    SELECT * ORDER BY event_type, timestamp
);
```

**Особенности ClickHouse индексов:**
- Primary Key **НЕ уникален** (в отличие от PostgreSQL)
- Skip indexes занимают мало места
- Разреженность индексов — компромисс между размером и скоростью

---

#### Вопрос 4: Зачем нужны primary key и order by? Какую задачу решает каждый из них?

**Ответ:**

**В ClickHouse PRIMARY KEY и ORDER BY — разные вещи!**

**ORDER BY:**
- Определяет **физический порядок хранения** данных на диске
- Обязательный для MergeTree
- Влияет на производительность запросов

```sql
CREATE TABLE events (
    user_id UInt64,
    event_type String,
    timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (user_id, timestamp);
-- Данные физически отсортированы по user_id, потом timestamp
```

**Задача ORDER BY:**
1. **Быстрые range queries** по отсортированным колонкам
2. **Эффективная компрессия** (похожие значения рядом)
3. **Merge операции** (при слиянии частей)

**PRIMARY KEY:**
- Определяет **разреженный индекс** для быстрой фильтрации
- Необязательный (если нет, используется ORDER BY)
- Должен быть **префиксом** ORDER BY

```sql
CREATE TABLE events (
    user_id UInt64,
    event_type String,
    timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (user_id, event_type, timestamp)
PRIMARY KEY (user_id);
-- Primary key — только user_id
-- Order by — user_id, event_type, timestamp
```

**Задача PRIMARY KEY:**
1. **Быстрая фильтрация** в WHERE
2. **Пропуск блоков данных** (skip data blocks)
3. **Разреженность** — индекс занимает мало памяти

**Правила:**
```sql
-- ✅ ПРАВИЛЬНО: PRIMARY KEY — префикс ORDER BY
PRIMARY KEY (a, b)
ORDER BY (a, b, c)

-- ❌ НЕПРАВИЛЬНО: PRIMARY KEY не префикс
PRIMARY KEY (b, a)
ORDER BY (a, b, c)

-- ✅ ПРАВИЛЬНО: если PRIMARY KEY не указан, используется ORDER BY
ORDER BY (a, b, c)
-- PRIMARY KEY автоматически = (a, b, c)
```

---

#### Вопрос 5: Какие самые популярные индексы есть в PostgreSQL?

**Ответ:**

В PostgreSQL есть несколько типов индексов, самые популярные:

**1. B-tree (по умолчанию)**
- Используется для большинства случаев
- Поддерживает `=`, `<`, `>`, `<=`, `>=`, `BETWEEN`, `IN`
- Поддерживает сортировку (ORDER BY)

```sql
CREATE INDEX idx_users_email ON users(email);
-- По умолчанию B-tree
```

**2. Hash**
- Только для точного поиска (`=`)
- Быстрее B-tree для равенства
- Не поддерживает диапазоны

```sql
CREATE INDEX idx_hash ON users USING HASH(id);
```

**3. GIN (Generalized Inverted Index)**
- Для массивов, JSON, полнотекстового поиска
- Поиск элементов внутри составных типов

```sql
-- Для массивов
CREATE INDEX idx_tags ON posts USING GIN(tags);

-- Для JSON
CREATE INDEX idx_data ON logs USING GIN(data);

-- Для full-text search
CREATE INDEX idx_text ON articles USING GIN(to_tsvector('english', content));
```

**4. GiST (Generalized Search Tree)**
- Для геометрических данных (PostGIS)
- Для полнотекстового поиска
- Для диапазонов (ranges)

```sql
-- Для геоданных
CREATE INDEX idx_location ON places USING GIST(geom);

-- Для диапазонов
CREATE INDEX idx_dates ON bookings USING GIST(daterange);
```

**5. BRIN (Block Range Index)**
- Для очень больших таблиц с физической сортировкой
- Занимает мало места
- Хорош для timestamp/id колонок

```sql
CREATE INDEX idx_created ON logs USING BRIN(created_at);
```

**Когда использовать:**

| Индекс | Когда использовать |
|--------|-------------------|
| **B-tree** | Стандартные колонки, сортировка, диапазоны |
| **Hash** | Только точный поиск, большие таблицы |
| **GIN** | Массивы, JSON, full-text search |
| **GiST** | Геоданные, ranges, full-text |
| **BRIN** | Огромные таблицы с сортированными данными |

---

#### Вопрос 6: Как называется термин, описывающий степень уникальности поля?

**Ответ:**

**Кардинальность (Cardinality)** — термин, описывающий количество уникальных значений в колонке относительно общего количества строк.

**Определение:**
```
Кардинальность = количество уникальных значений / общее количество строк
```

**Типы кардинальности:**

**Высокая кардинальность:**
- Много уникальных значений
- Примеры: email, phone, user_id, UUID
```sql
-- Таблица users (1,000,000 строк)
-- email: 980,000 уникальных значений
-- Кардинальность: 980,000 / 1,000,000 = 0.98 (98%)
```

**Низкая кардинальность:**
- Мало уникальных значений
- Примеры: пол (М/Ж), статус (активен/неактивен), категория (1-10 значений)
```sql
-- Таблица users (1,000,000 строк)
-- gender: 2 уникальных значения (M, F)
-- Кардинальность: 2 / 1,000,000 = 0.000002 (0.0002%)
```

**Средняя кардинальность:**
- Умеренное количество уникальных значений
- Примеры: страна, город, возрастная группа
```sql
-- Таблица users (1,000,000 строк)
-- country: 195 уникальных значений
-- Кардинальность: 195 / 1,000,000 = 0.000195 (0.02%)
```

**Почему важно:**
- Влияет на эффективность индексов
- Высокая кардинальность → индекс эффективен
- Низкая кардинальность → индекс может быть неэффективен

---

#### Вопрос 7: Почему индекс должен быть по полю с высокой кардинальностью?

**Ответ:**

**Индексы наиболее эффективны на полях с высокой кардинальностью.**

**Причины:**

**1. Селективность (избирательность)**
- Высокая кардинальность → высокая селективность
- Индекс быстро отсекает большинство строк

```sql
-- Высокая кардинальность (email)
SELECT * FROM users WHERE email = 'user123@example.com';
-- Индекс находит 1 строку из 1,000,000 → отсекает 999,999 (99.9999%)

-- Низкая кардинальность (gender)
SELECT * FROM users WHERE gender = 'M';
-- Индекс находит 500,000 строк из 1,000,000 → отсекает только 50%
```

**2. Эффективность поиска**
- Индекс на высокой кардинальности → меньше шагов в B-tree
- Индекс на низкой кардинальности → много дублирующихся значений

```sql
-- Низкая кардинальность: индекс большой и медленный
CREATE INDEX idx_status ON orders(status);  -- 3 значения: pending, completed, cancelled
-- Индекс мало помогает, т.к. каждое значение встречается в ~33% строк

-- Высокая кардинальность: индекс компактный и быстрый
CREATE INDEX idx_order_id ON orders(order_id);  -- уникальные значения
-- Индекс эффективен, т.к. каждое значение уникально
```

**3. Cost-based optimizer решения**
- PostgreSQL может игнорировать индекс с низкой кардинальностью
- Full table scan может быть быстрее

```sql
-- Низкая кардинальность
SELECT * FROM users WHERE gender = 'M';
-- Планировщик выбирает Seq Scan вместо Index Scan
-- Причина: 50% таблицы всё равно нужно прочитать

-- Высокая кардинальность
SELECT * FROM users WHERE email = 'test@example.com';
-- Планировщик выбирает Index Scan
-- Причина: только 0.0001% таблицы
```

**Когда индекс на низкой кардинальности полезен:**

**1. Partial Index (частичный индекс)**
```sql
-- Если редкое значение
CREATE INDEX idx_pending_orders ON orders(status) WHERE status = 'pending';
-- Индексируем только 5% строк (pending заказы)
```

**2. Composite Index (составной индекс)**
```sql
-- Низкая кардинальность + высокая кардинальность
CREATE INDEX idx_country_user ON users(country, user_id);
-- country (низкая) сужает поиск, user_id (высокая) уточняет
```

**Правило:**
- **Высокая кардинальность** (>50% уникальных) → индекс эффективен
- **Средняя кардинальность** (10-50%) → индекс может быть полезен
- **Низкая кардинальность** (<10%) → индекс обычно неэффективен

---

#### Вопрос 8: Как понять, что используется индекс в таблице?

**Ответ:**

Есть несколько способов проверить использование индексов:

**1. EXPLAIN / EXPLAIN ANALYZE (PostgreSQL)**

```sql
-- EXPLAIN показывает план без выполнения
EXPLAIN SELECT * FROM users WHERE email = 'test@example.com';

-- Результат с индексом:
Index Scan using idx_users_email on users  (cost=0.42..8.44 rows=1 width=100)
  Index Cond: (email = 'test@example.com'::text)

-- Результат без индекса:
Seq Scan on users  (cost=0.00..15406.00 rows=1 width=100)
  Filter: (email = 'test@example.com'::text)
```

```sql
-- EXPLAIN ANALYZE выполняет запрос и показывает реальное время
EXPLAIN ANALYZE SELECT * FROM users WHERE email = 'test@example.com';

-- Результат:
Index Scan using idx_users_email on users  (cost=0.42..8.44 rows=1 width=100) (actual time=0.025..0.027 rows=1 loops=1)
  Index Cond: (email = 'test@example.com'::text)
Planning Time: 0.123 ms
Execution Time: 0.051 ms
```

**2. Статистика использования индексов**

```sql
-- Проверить, используется ли индекс
SELECT 
    schemaname,
    tablename,
    indexname,
    idx_scan,           -- количество сканирований индекса
    idx_tup_read,       -- строк прочитано через индекс
    idx_tup_fetch       -- строк получено из таблицы
FROM pg_stat_user_indexes
WHERE tablename = 'users'
ORDER BY idx_scan DESC;
```

**3. Неиспользуемые индексы**

```sql
-- Найти индексы, которые никогда не использовались
SELECT 
    schemaname,
    tablename,
    indexname,
    idx_scan
FROM pg_stat_user_indexes
WHERE idx_scan = 0
AND indexname NOT LIKE '%_pkey';  -- исключаем primary key
```

**4. Размер индексов**

```sql
-- Узнать размер индексов
SELECT 
    indexname,
    pg_size_pretty(pg_relation_size(indexname::regclass)) as index_size
FROM pg_indexes
WHERE tablename = 'users';
```

**Признаки использования индекса в EXPLAIN:**

| Признак | Индекс используется | Индекс НЕ используется |
|---------|---------------------|------------------------|
| **Операция** | Index Scan, Index Only Scan, Bitmap Index Scan | Seq Scan (Sequential Scan) |
| **Index Cond** | Присутствует | Отсутствует |
| **Filter** | Может быть | Обычно присутствует |
| **Cost** | Низкий (0.42..8.44) | Высокий (0.00..15406.00) |

---

#### Вопрос 9: Как узнать, применяется ли индекс в PostgreSQL?

**Ответ:**

**Основной способ — EXPLAIN и EXPLAIN ANALYZE:**

**1. EXPLAIN (план без выполнения)**

```sql
EXPLAIN SELECT * FROM users WHERE email = 'test@example.com';
```

**Результаты:**

**Индекс используется:**
```
Index Scan using idx_users_email on users
  (cost=0.42..8.44 rows=1 width=100)
  Index Cond: (email = 'test@example.com'::text)
```

**Индекс НЕ используется:**
```
Seq Scan on users
  (cost=0.00..15406.00 rows=1 width=100)
  Filter: (email = 'test@example.com'::text)
```

**2. EXPLAIN ANALYZE (с реальным выполнением)**

```sql
EXPLAIN ANALYZE SELECT * FROM users WHERE email = 'test@example.com';
```

**Результат:**
```
Index Scan using idx_users_email on users
  (cost=0.42..8.44 rows=1 width=100)
  (actual time=0.025..0.027 rows=1 loops=1)
  Index Cond: (email = 'test@example.com'::text)
Planning Time: 0.123 ms
Execution Time: 0.051 ms
```

**Показатели:**
- **actual time** — реальное время выполнения
- **rows** — сколько строк вернулось (фактически)
- **cost** — оценка стоимости планировщиком

**3. EXPLAIN (BUFFERS, ANALYZE)**

```sql
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM users WHERE email = 'test@example.com';
```

**Показывает:**
- **shared hit** — блоки из кеша
- **shared read** — блоки с диска
- **temp read/written** — временные файлы

**4. Типы сканирования (Scan types)**

| Тип | Описание | Индекс? |
|-----|----------|---------|
| **Seq Scan** | Полное сканирование таблицы | ❌ Нет |
| **Index Scan** | Сканирование через индекс | ✅ Да |
| **Index Only Scan** | Только индекс (covering index) | ✅ Да (лучше) |
| **Bitmap Index Scan** | Индекс + битовая карта | ✅ Да |
| **Bitmap Heap Scan** | Чтение кучи по битовой карте | Частично |

**5. Почему индекс может не применяться?**

```sql
-- Функции на колонке
SELECT * FROM users WHERE LOWER(email) = 'test@example.com';
-- Решение: функциональный индекс
CREATE INDEX idx_lower_email ON users(LOWER(email));

-- Неявное приведение типов
SELECT * FROM users WHERE id = '123';  -- id — integer, '123' — text
-- Решение: правильный тип
SELECT * FROM users WHERE id = 123;

-- OR условие
SELECT * FROM users WHERE email = 'test@example.com' OR name = 'John';
-- Может не использовать индекс

-- Низкая селективность
SELECT * FROM users WHERE gender = 'M';
-- Если M — 50% таблицы, планировщик выберет Seq Scan
```

**6. Визуализация с EXPLAIN**

```sql
-- Выводит визуальный план
EXPLAIN (FORMAT JSON) SELECT ...;
-- Можно вставить в https://explain.depesz.com/
```

---

#### Вопрос 10: Какой лучший и худший символ в EXPLAIN?

**Ответ:**

В выводе EXPLAIN есть ключевые индикаторы эффективности запроса.

**Лучшие символы/операции (быстро, эффективно):**

**1. → (стрелка) в Index Scan**
```
Index Scan using idx_users_email
  → означает прямой доступ через индекс (быстро)
```

**2. Index Only Scan**
```
Index Only Scan using idx_covering
  → данные берутся только из индекса, без обращения к таблице
  → самый быстрый вариант
```

**3. Bitmap Index Scan (для больших выборок)**
```
Bitmap Index Scan on idx_status
  → эффективен для средних выборок (10-30% таблицы)
```

**4. Низкий cost**
```
(cost=0.42..8.44 rows=1)
  → маленькие числа = быстрый запрос
```

**Худшие символы/операции (медленно, неэффективно):**

**1. Seq Scan (полное сканирование)**
```
Seq Scan on users
  → читает всю таблицу построчно
  → худший вариант для больших таблиц
```

**2. Filter (фильтрация после чтения)**
```
Seq Scan on users
  Filter: (email = 'test@example.com')
  → читает все строки, потом фильтрует
  → индекс не используется
```

**3. Nested Loop (вложенный цикл)**
```
Nested Loop  (cost=0.00..150000.00)
  → для каждой строки из первой таблицы сканирует вторую
  → O(n*m) сложность
  → плохо для больших таблиц без индексов
```

**4. Высокий cost**
```
(cost=0.00..150000.00 rows=1000000)
  → большие числа = медленный запрос
```

**5. Rows Removed by Filter**
```
Seq Scan on users  (actual time=0.010..123.456 rows=1 loops=1)
  Filter: (status = 'active')
  Rows Removed by Filter: 999999
  → прочитали 1,000,000 строк, вернули 1
  → очень неэффективно
```

**Сравнение:**

| Операция | Символ | Скорость | Когда бывает |
|----------|--------|----------|--------------|
| **Index Only Scan** | ✅ | Очень быстро | Covering index |
| **Index Scan** | ✅ | Быстро | Индекс есть и используется |
| **Bitmap Index Scan** | ✅ | Средне | Средние выборки |
| **Seq Scan** | ⚠️ | Медленно | Нет индекса / низкая селективность |
| **Filter** | ❌ | Медленно | Индекс не подходит |
| **Nested Loop** (без индекса) | ❌ | Очень медленно | JOIN без индекса |

**Пример хорошего плана:**
```
Index Only Scan using idx_email_name on users  (cost=0.42..8.44 rows=1)
  Index Cond: (email = 'test@example.com')
  Planning Time: 0.123 ms
  Execution Time: 0.051 ms
```

**Пример плохого плана:**
```
Seq Scan on users  (cost=0.00..150000.00 rows=1)
  Filter: (email = 'test@example.com')
  Rows Removed by Filter: 999999
  Planning Time: 0.234 ms
  Execution Time: 1234.567 ms
```

**Правило:**
- ✅ Index Scan / Index Only Scan → хорошо
- ⚠️ Bitmap Scan → приемлемо
- ❌ Seq Scan + Filter → плохо
- ❌ Seq Scan + Rows Removed → очень плохо

---

#### Вопрос 11: Когда индекс может не подхватываться?

**Ответ:**

Индекс может не использоваться по нескольким причинам:

**1. Функции на индексированной колонке**

```sql
-- Индекс НЕ используется
SELECT * FROM users WHERE UPPER(email) = 'TEST@EXAMPLE.COM';
SELECT * FROM users WHERE email LIKE '%@example.com';  -- начинается с %

-- Решение: функциональный индекс
CREATE INDEX idx_upper_email ON users(UPPER(email));
SELECT * FROM users WHERE UPPER(email) = 'TEST@EXAMPLE.COM';  -- теперь работает
```

**2. Неявное приведение типов**

```sql
-- id — integer, '123' — text
SELECT * FROM users WHERE id = '123';  -- индекс может не работать

-- Решение: правильный тип
SELECT * FROM users WHERE id = 123;
```

**3. Низкая селективность (плохая кардинальность)**

```sql
-- gender имеет 2 значения (M/F)
SELECT * FROM users WHERE gender = 'M';
-- Если M — 50% таблицы, планировщик выберет Seq Scan
-- Причина: быстрее прочитать всю таблицу, чем индекс + таблицу

-- Решение: partial index для редких значений
CREATE INDEX idx_rare_status ON users(status) WHERE status = 'banned';
-- Индексируем только 1% строк
```

**4. OR условие без индексов на всех колонках**

```sql
-- Только один индекс существует
CREATE INDEX idx_email ON users(email);

-- OR с неиндексированной колонкой
SELECT * FROM users WHERE email = 'test@example.com' OR name = 'John';
-- Индекс может не использоваться

-- Решение: индексы на обе колонки
CREATE INDEX idx_name ON users(name);
```

**5. NOT, !=, <> операторы**

```sql
-- Индекс обычно не используется
SELECT * FROM users WHERE status != 'active';
SELECT * FROM users WHERE NOT (status = 'active');

-- Решение: переписать запрос или partial index
SELECT * FROM users WHERE status IN ('pending', 'blocked');
```

**6. Арифметические операции на колонке**

```sql
-- Индекс НЕ используется
SELECT * FROM orders WHERE price * 1.2 > 100;
SELECT * FROM orders WHERE price + 10 = 110;

-- Решение: перенести операцию на правую сторону
SELECT * FROM orders WHERE price > 100 / 1.2;
SELECT * FROM orders WHERE price = 110 - 10;
```

**7. Неправильный порядок колонок в составном индексе**

```sql
-- Составной индекс
CREATE INDEX idx_country_city ON users(country, city);

-- Индекс используется
SELECT * FROM users WHERE country = 'USA' AND city = 'New York';  ✅
SELECT * FROM users WHERE country = 'USA';  ✅

-- Индекс НЕ используется (пропущена первая колонка)
SELECT * FROM users WHERE city = 'New York';  ❌

-- Решение: создать отдельный индекс на city
CREATE INDEX idx_city ON users(city);
```

**8. LIKE с подстановочным знаком в начале**

```sql
-- Индекс НЕ используется
SELECT * FROM users WHERE email LIKE '%example.com';

-- Индекс используется
SELECT * FROM users WHERE email LIKE 'test@%';

-- Решение для full-text: GIN индекс
CREATE INDEX idx_email_gin ON users USING GIN(email gin_trgm_ops);
-- Нужно расширение: CREATE EXTENSION pg_trgm;
```

**9. Устаревшая статистика**

```sql
-- Планировщик использует устаревшую статистику
-- Решение: обновить статистику
ANALYZE users;

-- Для всей базы
ANALYZE;
```

**10. Запрос возвращает слишком много строк**

```sql
-- Если запрос вернёт >30% таблицы
SELECT * FROM users WHERE age > 18;  -- 80% пользователей

-- Планировщик решает: Seq Scan быстрее
-- Причина: Index Scan + 80% table reads медленнее полного Seq Scan
```

**11. Маленький размер таблицы**

```sql
-- Таблица <10,000 строк
-- Планировщик может выбрать Seq Scan
-- Причина: overhead индекса больше, чем выгода
```

**12. Отключённые индексы**

```sql
-- Проверить, включён ли индекс
SELECT indisvalid FROM pg_index WHERE indexrelid = 'idx_users_email'::regclass;

-- Включить использование индексов (если отключено)
SET enable_indexscan = on;
SET enable_bitmapscan = on;
```

**Как диагностировать:**

```sql
-- Используйте EXPLAIN ANALYZE
EXPLAIN ANALYZE SELECT * FROM users WHERE ...;

-- Проверьте причину в плане:
-- - Seq Scan + Filter → индекс не используется
-- - Index Scan → индекс работает
```

---

## 💻 Практика

(В исходном файле не было практических задач)

---

[← На главную](../README.md)