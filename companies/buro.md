[← На главную](../README.md)

# 📋 Бюро

Вопросы с собеседований в Бюро.

**Стек:** SQL, Airflow, Analytics

**Чем предстоит заниматься**:
Разработкой архитектуры источников данных и интеграций;
Участием в процессе формирования моделей данных и дата-контрактов;
Взаимодействием с заказчиками и разработчиками;
Участием в проектах по развитию DWH;
Разработкой скриптов на SQL и Python.

**Что мы ожидаем**:
Опыт работы с базами данных в качестве разработчика от 2 лет;
Знание Spark - будет плюсом;
Свободное владение SQL;
Есть опыт работы с PosgreSQL, ClickHouse, Kafka, AirFlow, Grafana;
Понимаете теорию СУБД и ETL-процессов.

---

## 💁‍♂️ Профессиональный опыт

### Вопрос 1: Что вы ищете для себя на этой позиции?
### Вопрос 2: Кто ставил вам задачи в вашем последнем проекте?
### Вопрос 3: Как строился процесс работы вашей команды?
### Вопрос 4: Приходилось ли вам настраивать CI/CD пайплайны?
### Вопрос 5: Был ли опыт написания DAGов?
### Вопрос 6: Использовали ли вы многоуровневые операции для группировок?
### Вопрос 7: С какими движками ClickHouse вам приходилось работать?
### Вопрос 8: Приходилось ли вам оптимизировать таблицы в ClickHouse?
### Вопрос 9: Что нужно сделать, чтобы оптимально перечитать партицию за предыдущий день в ClickHouse?
### Вопрос 10: Как бы вы реализовали удаление партиций и перезапись данных в ClickHouse и Greenplum?
### Вопрос 11: Что происходит, если какая-то часть данных по ключу была удалена?
### Вопрос 12: Какие операции удаления/обновления существуют в ClickHouse?
### Вопрос 8: С какими операторами вам приходилось работать?

---

## 📖 Теория

### Вопрос 1: В чем разница между GROUP BY и HAVING?

**Ответ:**

- **GROUP BY** — получает строки ДО агрегации (вместе с WHERE)
- **HAVING** — фильтрует результаты ПОСЛЕ агрегации

```sql
SELECT department, COUNT(*) as cnt
FROM employees
WHERE salary > 50000
GROUP BY department
HAVING COUNT(*) > 5;
```

---

### Вопрос 2: Отличие оконных функций от агрегации?

**Ответ:**

- **Агрегация** — уменьшает количество строк (GROUP BY)
- **Оконная функция** — сохраняет все строки и добавляет вычисленное поле

```sql
-- Агрегация: 3 строки
SELECT department, SUM(salary) FROM employees GROUP BY department;

-- Оконная функция: все строки
SELECT *, SUM(salary) OVER (PARTITION BY department) FROM employees;
```

---

### Вопрос 3: Как посчитать сумму нарастающим итогом с помощью оконной функции?

**Ответ:**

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

---

### Вопрос 4: Чем отличаются ранжирующие оконные функции?

**Ответ:**

- **ROW_NUMBER()** — 1, 2, 3, 4... (всегда уникальные)
- **RANK()** — 1, 2, 2, 4... (с пробелами при равенстве)
- **DENSE_RANK()** — 1, 2, 2, 3... (без пробелов)
- **LAG() / LEAD()** — значения из соседних строк

---

### Вопрос 5: Какие физические типы JOIN существуют?

**Ответ:**

- **Hash Join** — строит хеш-таблицу из меньшей таблицы
- **Sort Merge Join** — сортирует обе таблицы и объединяет
- **Nested Loop Join** — для каждой строки проходит по другой таблице

---

### Вопрос 6: Как написать условие, чтобы получить Hash Join?

**Ответ:**

Hash Join выбирается автоматически для больших таблиц с условием равенства:

```sql
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id;
```

Чтобы принудить Hash Join:
```sql
-- PostgreSQL
SELECT /*+ HASH(t2) */ * FROM t1 JOIN t2 ON t1.id = t2.id;

-- MySQL
SELECT * FROM t1 JOIN t2 USE INDEX (idx) ON t1.id = t2.id;
```

---

### Вопрос 7: Что скажет каждый из физических JOIN'ов в плане запроса?

**Ответ:**

- **Hash Join** → "Hash Join" (две таблицы большие)
- **Sort Merge Join** → "Merge Join" (таблицы отсортированы)
- **Nested Loop Join** → "Nested Loop" (одна таблица маленькая)

Узнать через `EXPLAIN`:
```sql
EXPLAIN SELECT * FROM t1 JOIN t2 ON t1.id = t2.id;
```

---

### Вопрос 8: Как обеспечить идемпотентность загрузки с помощью движков?

**Ответ:**

- **ReplacingMergeTree** — обновляет старые версии по полю version
- **SummingMergeTree** — суммирует значения при merge'е
- **DeduplicatingMergeTree** — автоматически удаляет дубликаты

```sql
CREATE TABLE events (
    id UInt32,
    event String,
    version UInt32
)
ENGINE = ReplacingMergeTree(version)
ORDER BY id;
```

---

### Вопрос 9: Как происходят DML операции?

**Ответ:**

- **INSERT** — добавляет новые данные в таблицу
- **UPDATE** — изменяет существующие данные (внутренне DELETE + INSERT)
- **DELETE** — удаляет данные (маркирует как удаленные)

Все DML операции требуют перезаписи блоков данных.

---

### Вопрос 10: Можно ли обновлять данные в ClickHouse?

**Ответ:**

Да, с помощью `ALTER TABLE ... UPDATE`, но это дорогая операция:

```sql
ALTER TABLE events UPDATE event_name = 'new_name' WHERE id = 1;
```

Рекомендуется использовать **ReplacingMergeTree** вместо UPDATE для более эффективной работы.

---

### Вопрос 11: Как работает операция UPDATE в ClickHouse?

**Ответ:**

UPDATE в ClickHouse:
1. Находит блоки данных, содержащие строки для обновления
2. Перезаписывает весь блок с измененными значениями
3. Требует мутацию таблицы (дорогая операция)

Внутренне похожа на DELETE + INSERT. Для часто обновляемых данных лучше использовать **ReplacingMergeTree**.

---

### Вопрос 12: Будут ли видны дубликаты сразу в движках Collapse и ReplacingMergeTree?

**Ответ:**

Нет, дубликаты удаляются только при **MERGE** частей таблицы:

- **ReplacingMergeTree** — при merge выбирает запись с максимальной версией
- **CollapsingMergeTree** — при merge удаляет пары (добавление и удаление)

Без merge дубликаты видны в SELECT.

```sql
OPTIMIZE TABLE events;  -- Принудительно выполнить merge
```

---

### Вопрос 13: Чем MATERIALIZED VIEW в ClickHouse отличается от других СУБД?

**Ответ:**

В ClickHouse **MATERIALIZED VIEW**:
- Автоматически заполняется при INSERT в исходную таблицу
- Можно выбирать результаты SELECT из представления
- Может иметь свой ENGINE

В других СУБД обычно:
- Требуют ручного обновления
- Меньше оптимизаций

```sql
CREATE MATERIALIZED VIEW logs_summary AS
SELECT server_id, COUNT(*) as cnt
FROM logs
GROUP BY server_id;
```

---

### Вопрос 14: Отличие XCom от Variable в Airflow?

**Ответ:**

| Параметр | XCom | Variable |
|----------|------|----------|
| Хранилище | В базе Airflow (temporality) | В базе Airflow (persistent) |
| Область | Task-to-Task (между тасками) | Global (для всего DAG'а) |
| TTL | Автоматически удаляется | Вручную или по расписанию |
| Размер | Ограничен (~48KB по умолчанию) | Больше (зависит от БД) |
| Использование | Передача данных между тасками | Конфигурация, флаги |

---

### Вопрос 15: Как помещаются и вычитываются данные из XCom?

**Ответ:**

**Помещение (Push):**
```python
task.xcom_push(key='my_key', value=data)
# или просто return value
```

**Вычитывание (Pull):**
```python
value = task.xcom_pull(task_ids='previous_task', key='my_key')
# или {{ task_instance.xcom_pull(task_ids='prev_task') }} в Jinja
```

---

### Вопрос 16: Зачем нужны Sensors в Airflow?

**Ответ:**

**Назначение:** Ждут наступления условия перед выполнением следующей задачи.

**Типовые сценарии:**
- **FileSensor** — ждет появления файла
- **ExternalTaskSensor** — ждет завершения другого DAG'а
- **SqlSensor** — ждет результата SQL запроса
- **HttpSensor** — ждет HTTP ответа
- **TimeSensor** — ждет определенного времени

---

### Вопрос 17: Как создать свой оператор в Airflow?

**Ответ:**

```python
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class CustomOperator(BaseOperator):
    @apply_defaults
    def __init__(self, param1, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.param1 = param1
    
    def execute(self, context):
        # Ваша логика
        print(f"Выполняю с параметром: {self.param1}")
```

---

### Вопрос 18: Для чего нужен свой оператор?

**Ответ:**

- Переиспользование логики в нескольких DAG'ах
- Инкапсуляция сложной логики
- Лучшая читаемость DAG'а
- Упрощение тестирования

---

### Вопрос 19: В чем плюс кастомного оператора перед Python код в PythonOperator?

**Ответ:**

| Параметр | Custom Operator | PythonOperator |
|----------|-----------------|----------------|
| Переиспользование | ✅ Да (в разных DAG'ах) | ❌ Нет (привязано к DAG'у) |
| Читаемость | ✅ Чистый код | ❌ Много логики внутри |
| Параметризация | ✅ Через конструктор | ❌ Через op_kwargs |
| Тестирование | ✅ Легче | ❌ Сложнее |

---

### Вопрос 20: Из каких компонентов состоит Spark?

**Ответ:**

- **Driver** — координирует выполнение DAG'а
- **Executor** — выполняет задачи на узлах
- **Cluster Manager** — управляет ресурсами (YARN, Kubernetes, Standalone)
- **RDD / DataFrame / Dataset** — структуры данных
- **Catalyst** — оптимизатор запросов

---

### Вопрос 21: Какие стратегии оптимизации в Spark применять сразу, а какие — при деградации?

**Ответ:**

**Сразу (базовые):**
- Правильное количество partitions
- Правильный формат файлов (Parquet вместо CSV)
- Кэширование горячих данных

**При деградации (сложные):**
- Tuning memory allocation
- Настройка shuffle параллелизма
- Использование broadcast join
- Query plan optimization

---

### Вопрос 22: Каковы основные причины перекоса данных и как его устранять?

**Ответ:**

**Причины:**
- Распределение по ключу с низкой кардинальностью
- NULL значения в ключе JOIN
- Дата как ключ распределения

**Решение:**
- Перераспределить по другому ключу
- Добавить **salt** (случайное число)
- Использовать broadcast join для маленьких таблиц

```python
from pyspark.sql.functions import rand, col
df_salted = df.withColumn("salt", (rand() * 100).cast("int"))
df_balanced = df_salted.repartition(200, col("key"), col("salt"))
```

---

### Вопрос 23: Что не так с shuffle и как их избегать?

**Ответ:**

**Проблемы shuffle:**
- Самая дорогая операция (передача данных по сети)
- Может привести к OOM
- Замедляет job в 10+ раз

**Как избегать:**
- Использовать **broadcast join** для маленьких таблиц
- Предварительно отсортировать данные
- Минимизировать GROUP BY операции
- Использовать reduceByKey вместо groupByKey

---

### Вопрос 24: Как подсчитать слова в большом файле и вывести топ-10?

**Ответ:**

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WordCount").getOrCreate()
sc = spark.sparkContext

# Способ 1: RDD
rdd = sc.textFile("path/to/file.txt") \
    .flatMap(lambda line: line.split()) \
    .map(lambda word: (word, 1)) \
    .reduceByKey(lambda a, b: a + b) \
    .sortBy(lambda x: x[1], ascending=False) \
    .take(10)

# Способ 2: DataFrame
df = spark.read.text("path/to/file.txt")
words = df.rdd.flatMap(lambda row: row[0].split()) \
    .toDF(["word"]) \
    .groupBy("word").count() \
    .orderBy("count", ascending=False) \
    .limit(10)

words.show()
```

---

### Вопрос 25: Как отсортировать словарь по значению?

**Ответ:**

```python
# Python
data = {'a': 3, 'b': 1, 'c': 2}

# Способ 1: sorted
sorted_dict = dict(sorted(data.items(), key=lambda x: x[1], reverse=True))
# {'a': 3, 'c': 2, 'b': 1}

# Способ 2: OrderedDict
from collections import OrderedDict
sorted_dict = OrderedDict(sorted(data.items(), key=lambda x: x[1], reverse=True))

# Способ 3: просто список кортежей
sorted_list = sorted(data.items(), key=lambda x: x[1], reverse=True)
```

---

### Вопрос 26: Что такое lambda и когда ее используют?

**Ответ:**

**Lambda** — анонимная функция в Python для небольших однострочных операций.

```python
# Обычная функция
def add(x, y):
    return x + y

# Lambda эквивалент
add = lambda x, y: x + y

# Типовые использования
# map
numbers = [1, 2, 3]
squared = list(map(lambda x: x**2, numbers))  # [1, 4, 9]

# filter
evens = list(filter(lambda x: x % 2 == 0, numbers))  # [2]

# sorted
data = [(1, 'b'), (2, 'a')]
sorted_data = sorted(data, key=lambda x: x[1])  # [(2, 'a'), (1, 'b')]

# Spark
rdd.map(lambda x: x * 2)
```

---

### Вопрос 27: Что выдаст запрос?

**Таблица a:**

| id | name |
|----|------|
| 1  | aaa  |
| 2  | bbb  |
| 3  | ccc  |

**Таблица b:**

| id | name  |
|----|-------|
| 1  | xxx   |
| 1  | yyy   |
| 2  | zzz   |
| 4  | wwww  |

**SQL-запрос:**

```sql
SELECT * FROM a FULL JOIN b USING(id)
```

**Результат:**

| id | name |
|----|------|
| 1  | aaa  |
| 1  | aaa  |
| 2  | bbb  |
| 3  | ccc  |
| 4  | NULL |

**Пояснение:**

FULL JOIN возвращает все строки из обеих таблиц:
- id=1: aaa присоединяется к xxx и yyy (2 строки)
- id=2: bbb присоединяется к zzz (1 строка)
- id=3: ccc из таблицы a (нет в b)
- id=4: wwww из таблицы b (нет в a) — но USING исключит строки без совпадения id, так что NULL

---

[← На главную](../README.md)