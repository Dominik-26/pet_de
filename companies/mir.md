[← На главную](../README.md)

# 🌍 МИР

Вопросы с собеседований в МИР.

**Стек:** Backend, Python, DevOps, Interviewing questions

---

## 💁‍♂️ Профессиональный опыт

### Вопрос 1: С какими языками приходилось работать и на каком уровне?

### Вопрос 2: Опишите практический опыт работы со Spark. Какие задачи решались с его помощью?

### Вопрос 3: Какие направления или типы задач вам наиболее интересны и почему? Что в работе приносит наибольшее профессиональное удовлетворение?

### Вопрос 4: Ваши ключевые критерии при выборе компании

### Вопрос 5: Как вы выстраиваете процесс своего профессионального развития?

### Вопрос 6: Опишите самую сложную профессиональную задачу, которую вы решали за последние 1-2 года. В чём заключались основные трудности, какие решения вы предложили и почему этот опыт можно считать успешным и ценным для вас?

## 📖 Теория

### Вопрос 1:Решались ли задачи распараллеливания обучения и средств применения с помощью Spark?

### Вопрос 2: Расскажите об архитектуре Spark.

```
Driver
   ↓
Cluster Manager (YARN/Kubernetes)
   ↓
Executor 1 ─ Executor 2 ─ Executor 3 ─ ... ─ Executor N
```

- **Driver** - координирует выполнение программы
- **Executor** - выполняет задачи
- **Task** - единица работы (часть partition'а)
- **Job** - полное действие (action)
- **Stage** - группа task'ов без shuffle

### Вопрос 3: Может ли в рамках одного приложения выполняться больше одной job?

### Вопрос 4: Один job соответсвтует одному куску кода, а чему соответствует один task?

### Вопрос 5: Что такое трансформации и действия в Spark?

- **Трансформация** - возвращает новый RDD/DataFrame (map, filter, join)
- **Действие** - выполняет вычисление и возвращает результат (collect, save, count)

### Вопрос 6: Приведите примеры методов, вызывающих shuffle.

### Вопрос 7: Какие методы используются для изменения количества партиций с 200 до 1000?

### Вопрос 8: Чем отличаются coalesce и repartition по выполнению?

### Вопрос 9: В чём разница между cache() и persist()?

### Вопрос 10: Что такое broadcast join?

```python
from pyspark.sql.functions import broadcast

# Маленькая таблица (<2GB)
small_df = spark.read.parquet("small_data")  # ~500MB
large_df = spark.read.parquet("large_data")  # ~50GB

# Broadcast маленькую
result = large_df.join(
    broadcast(small_df),
    "key"
)

# Без broadcast: Shuffle обе таблицы (50GB по сети)
# С broadcast: Только 500MB отправляется на executor'ы
```

### Вопрос 11: Какие ограничения накладываются на broadcast join?

- Размер маленькой таблицы < `spark.sql.autoBroadcastJoinThreshold` (10GB по умолчанию)
- Не работает с coalesce (нужна repartition)
- Не все операции поддерживают broadcast

### Вопрос 12: Какие источники данных использовались для Spark?

### Вопрос 13: Как осуществлялось чтение данных из Greenplum в ClickHouse через нативную интеграцию или JDBC?

### Вопрос 14: Есть приложение, которое читает данные из базы и пишет в HDFS. Указана статическая локация ресурсов, 5 экзекьюторов по 2 ядра каждый. Сколько будет соединений к базе?

### Вопрос 15: Как обеспечить распараллеливание загрузки из базы Greenplum в HDFS с помощью Spark, если есть поле с автоинкрементом, чтобы избежать чтения в одну партицию?

**Загрузить 100GB из Greenplum в HDFS параллельно.**

```python
# JDBC с partitionColumn
df = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://greenplum:5432/db") \
    .option("dbtable", "huge_table") \
    .option("user", "user") \
    .option("password", "pass") \
    .option("numPartitions", "100") \
    .option("partitionColumn", "id_auto") \
    .option("lowerBound", "1") \
    .option("upperBound", "10000000") \
    .load()

# Каждой partition'у назначается диапазон ID
# Partition 1: id BETWEEN 1 AND 100000
# Partition 2: id BETWEEN 100001 AND 200000
# ...
# Partition 100: id BETWEEN 9900001 AND 10000000

# Каждая partition читается отдельно в параллели
df.repartition(200).write.parquet("/path/to/hdfs/output")
```

### Вопрос 16: Вы загружаете ежедневную партицию в ClickHouse. Как обеспечить идемпотентность загрузки, если при перезагрузке данные сохраняются на выходе? Как должен быть устроен ETL-процесс?

**Ежедневная партиция, как сделать идемпотентность при перезагрузке?**

```python
from pyspark.sql.functions import col, row_number, current_timestamp
from pyspark.sql.window import Window

# 1. Читаем с фильтром по дате
df = spark.read.parquet("/data/source") \
    .filter(col("date") == current_date())

# 2. Дедупликируем (оставляем последнее обновление)
dedup = df \
    .withColumn("row_num", 
        row_number().over(
            Window.partitionBy("id").orderBy(col("updated_at").desc)
        )
    ) \
    .filter(col("row_num") == 1) \
    .drop("row_num")

# 3. Добавляем версию (для ReplacingMergeTree)
versioned = dedup.withColumn("version", 
    current_timestamp().cast("long")
)

# 4. Загружаем в ClickHouse
versioned.write \
    .format("clickhouse") \
    .mode("append") \
    .save("...")

# В ClickHouse используем:
# CREATE TABLE events
# ENGINE = ReplacingMergeTree(version)
# ORDER BY (id, date)
# PARTITION BY date
#
# Новая версия автоматически заменит старую!
```

### Вопрос 17: Как писать и читать данные из Kafka с помощью Spark?

```python
# Streaming
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "topic_name") \
    .option("startingOffsets", "earliest")
    .load()

# Распарсить JSON
parsed = df.select(
    from_json(col("value").cast("string"), schema)
        .alias("data")
) .select("data.*")

# Batch загрузка
batch_df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "topic_name") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()
```

### Вопрос 18: Как осуществлялась загрузка near real-time или batch?

### Вопрос 19: При чтении топика Spark'ом какое ограничение на параллелизм?

### Вопрос 20: Какие компоненты у HDFS?

- **NameNode** - управление метаданными
- **DataNode** - хранение данных
- **Secondary NameNode** - восстановление NameNode

### Вопрос 21: Как обеспечивается свойство отказоустойчивости в HDFS?

### Вопрос 22: Какой элемент является атомарным для хранения данных в HDFS?

### Вопрос 23: Как лучше хранить много больших файлов и мало маленьких? По умолчанию размер блока 128 МБ. Если в папке лежит 1 ГБ данных, на сколько файлов вы бы разложили данные?

### Вопрос 24: Какие операторы использовались? Насколько сложные пайплайны в Airflow? Как настраивались алерты и контроль SLA? Как это было настроено внутри планировщика?

### Вопрос 25: Как связать два разных DAG в Airflow, чтобы второй не стартовал, пока первый не завершится?

### Вопрос 26: За что отвечает SparkSQLShufflePartitions? Какое значение по умолчанию? В какую сторону его можно изменить и зачем?

```python
spark.conf.set("spark.sql.shuffle.partitions", "500")
# По умолчанию: 200
# Увеличивай если:
#   - Слишком много памяти используется на partition
#   - Нужно параллелизировать
```

### Вопрос 27: Простой groupBy на DataFrame, за которым следует count(). Какая механика работы приложения? Где будет shuffle? Как распределяются данные между экзекьюторами? Что происходит после shuffle?

**Задача:**
Простой `groupBy` на DataFrame, потом `count`. Какая механика?

```python
df = spark.read.parquet("data.parquet")
result = df.groupBy("category").count()

# ЭТАП 1: SHUFFLE WRITE
#   - Executor1 читает partition
#   - Хеширует по "category"
#   - Пишет на диск в shuffle buckets

# ЭТАП 2: SHUFFLE TRANSPORT (по сети)
#   - Данные передаются от одного executor'а другому

# ЭТАП 3: SHUFFLE READ
#   - Executor получает все категории своего диапазона

# ЭТАП 4: AGGREGATION
#   - Считает count по каждой категории
```

### Вопрос 28: Данные в Parquet, есть поле user_category, делается groupBy по нему и count. Какой жизненный цикл у строки на экзекьюторе, а потом что? Как двигаются данные?

**Данные в Parquet с полем user_category. GroupBy + count.**

```python
# Жизненный путь строки:
# 1. Spark читает метаданные Parquet
# 2. Определяет 4 partition (по HDFS блокам)
# 3. Launcher task'и рядом с данными (data locality)
# 4. Executor читает HDFS блок в память
# 5. Parquet decoder распаковывает колонки
# 6. Extractит только нужные: user_category
# 7. Хеширует по user_category -> bucket
# 8. Пишет на диск для shuffle
# 9. SHUFFLE: передает по сети
# 10. Целевой executor получает все категории
# 11. COUNT по каждой категории
# 12. Результат в финальный RDD
# 13. collect() передает результат в Driver

# В Spark UI видишь:
# Stage 1: Read Parquet (N tasks - по размеру блока)
# Stage 2: Shuffle Write (N tasks)
# Stage 3: Shuffle Read & Aggregate (spark.sql.shuffle.partitions tasks)
```

### Вопрос 29: Какой план выполнения будет виден в Spark UI?

В Spark UI видны три основных компонента плана выполнения:​

- Logical Plan — логический план операций, описывающий логику трансформаций данных на высокоуровневом языке, независимо от деталей выполнения

- Physical Plan — физический план выполнения, который определяет, как именно будет выполнен логический план на кластере. Показывает конкретные стратегии выполнения (типы join'ов, порядок обработки партиций)​

- DAG Visualization — визуализация направленного ациклического графа выполнения, где вершины представляют RDD'ы или DataFrame'ы, а рёбра представляют операции​

При щелчке на этапе (stage) в Spark UI можно увидеть DAG-визуализацию с группировкой узлов по операциям (BatchScan, WholeStageCodegen, Exchange и т.д.). Для DataFrame и SQL запросов это позволяет перекрёстно ссылаться на детали выполнения в SQL табе.

### Вопрос 30: В чём отличие client mode и cluster mode?

| Параметр             | Client Mode                                                                  | Cluster Mode                                                           |
| -------------------- | ---------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Расположение driver  | На клиентской машине, где была отправлена заявка на запуск                   | Внутри кластера на одном из рабочих узлов                              |
| Применение           | Разработка, интерактивное использование (spark-shell, PySpark), тестирование | Производственные задачи, когда требуется стабильность                  |
| Логи                 | Видны в терминале клиентаstackoverflow​                                      | Логи не видны в терминале, только в Spark History Server               |
| Жизненный цикл       | Клиент должен оставаться активным весь период выполнения                     | Клиент может отключиться сразу после отправки приложенияstackoverflow​ |
| Использование памяти | Локальная машина загружена driver'ом и executor'амиyoutube​                  | Ресурсы кластера распределены равномерно                               |
| Network зависимость  | Требует стабильного подключения к кластеру                                   | Более устойчив к разрывам соединения                                   |

### Вопрос 31: Был ли опыт написания своих операторов и сенсоров? Какие методы и классы переопределяли?

### Вопрос 32: Зачем нужен Jinja templating?

Jinja templating — это система подстановки переменных и функций в Airflow, работающая как "умный find-and-replace" инструмент.​

Основные причины использования:

- Динамичность — вместо жёсткого кодирования дат можно использовать динамические макросы. Например, вместо конкретной даты '2024-01-01' можно использовать {{ ds }} (data string) для текущей даты​

- Гибкость — позволяет создавать pipeline'ы, которые адаптируются к изменяющимся условиям без переписания кода​

- Переиспользование — одна DAG может работать с разными датами, параметрами и условиями без изменения исходного кода

Пример:

```python 
from airflow.operators.bash import BashOperator

BashOperator(
    task_id="process_data",
    bash_command="python process.py {{ ds }}"  # ds = execution_date в формате YYYY-MM-DD
)
```
### Вопрос 33: Как организован проброс даты в логику расчёта ETL?

Дата проходит в логику ETL несколькими способами:

1. Через контекст (context) — в каждом операторе доступен параметр context, содержащий информацию о выполнении:

```python 
def process_data(**context):
    execution_date = context['execution_date']  # или logical_date в Airflow 2.2+
    ds = context['ds']  # data string (YYYY-MM-DD формат)
```
2. Через Jinja templating — дата подставляется в команды операторов:

```python
BashOperator(
    bash_command="python etl.py --date={{ ds }}"
)
```
3. Через макросы — встроенные функции для работы с датами:

- {{ ds }} — текущая дата в формате YYYY-MM-DD

- {{ yesterday_ds }} — вчерашняя дата

- {{ macros.ds_add(ds, -7) }} — дата семь дней назад

- {{ data_interval_start }} — начало интервала данных

- {{ data_interval_end }} — конец интервала данных

4. Параметры DAG — через params в DAG:

```python
dag = DAG(
    'my_dag',
    params={'processing_date': '2024-01-01'}
)
```

### Вопрос 34: Как работает ветвление в DAG?

Ветвление в Airflow реализуется через BranchPythonOperator, который позволяет динамически выбирать, какие задачи выполнять дальше.​

Принцип работы:

```python
from airflow.operators.python import BranchPythonOperator
from airflow.operators.dummy import DummyOperator

def choose_branch(**context):
    if some_condition:
        return "branch_1"  # ID задачи для выполнения
    else:
        return "branch_2"  # Альтернативный ID задачи

with DAG('my_dag', ...) as dag:
    branching_step = BranchPythonOperator(
        task_id='branching_step',
        python_callable=choose_branch
    )
    
    branch_1 = DummyOperator(task_id='branch_1')
    branch_2 = DummyOperator(task_id='branch_2')
    
    branching_step >> [branch_1, branch_2]
```

### Вопрос 35: Как можно передавать данные между DAG'ами, кроме XCom?

XCom работает только внутри одного DAG run, поэтому для передачи данных между разными DAG'ами есть альтернативы:​

| Способ                          | Описание                                            | Использование                                    |
| ------------------------------- | --------------------------------------------------- | ------------------------------------------------ |
| Intermediate Storage            | Сохранение данных в S3, GCS, локальную папку и т.д. | Для больших объёмов данных и файлов              |
| Master-Slave DAG pattern        | Master DAG запускает Child DAG'и и передаёт конфиг  | Для организованных иерархических workflows       |
| External Variables              | Airflow Variables для хранения небольших данных     | Простые метаданные и конфигурация                |
| Database                        | Запись данных в БД, чтение из неё другим DAG'ом     | Постоянное хранилище, доступное из разных DAG'ов |
| Message Queue (Kafka, RabbitMQ) | Асинхронная передача сообщений                      | Сложные асинхронные workflows                    |
| API/REST                        | Один DAG вызывает API другого                       | Слабая связанность между DAG'ами                 |

### Вопрос 36: Что такое TaskGroup и SubDAG?

TaskGroup и SubDAG — это механизмы для группировки задач в DAG, но SubDAG устарел и больше не рекомендуется.

Различия: 
| Параметр     | TaskGroup                                       | SubDAG                                             |
| ------------ | ----------------------------------------------- | -------------------------------------------------- |
| Статус       | Современный, рекомендуется                      | Устарел (deprecated) в Airflow 2.0+                |
| Концепция    | Чисто UI группировка                            | Отдельная DAG внутри DAG                           |
| Расположение | Задачи остаются в исходной DAGairflow.apache​   | Создаёт новую DAG с собственным scheduler          |
| Сложность    | Простая: импортируй TaskGroup и оборачивай      | Сложная: нужна функция, DAG объект, SubdagOperator |
| Пулы (pools) | Соблюдаются из родительской DAGairflow.apache​  | Могут вызвать deadlock                             |
| Executor     | Тот же, что и у родительской DAGairflow.apache​ | Использует Sequential Executor по умолчанию        |

Пример TaskGroup:
```python
from airflow.utils.task_group import TaskGroup

with DAG('my_dag', ...) as dag:
    with TaskGroup('group_1') as group_1:
        task_1 = DummyOperator(task_id='task_1')
        task_2 = DummyOperator(task_id='task_2')
    
    with TaskGroup('group_2') as group_2:
        task_3 = DummyOperator(task_id='task_3')
    
    group_1 >> group_2
```

### Вопрос 37: Execution date или logical date? DAG выполняется каждый месяц 1-го числа в 10 часов, start_date — 1 апреля. Когда он отработает?

### Вопрос 38: А если DAG выполняется каждый месяц?

### Вопрос 39: Какие терминальные утилиты Airflow использовались?

### Вопрос 40: Как дозаполнить витрину за 2 года, если она грузится каждый день и это трудоёмкая задача?

---

## 💻 Практика

### Задача 1: Поиск подряд идущих транзакций

**Описание:**

Таблица содержит следующую информацию:
- `txn_id ` (INT) - монотонно увеличивающийся счетчик
- `sku ` (STRING ) - идентификатор товара

Найти товары, по которым имеются хотя бы три подряд идущие транзакции.

**Примеры:**

Для таблицы:

| txn_id | sku |
|--------|-----|
| 99     | A   |
| 100    | C   |
| 101    | C   |
| 102    | D   |
| 103    | D   |
| 104    | D   |
| 105    | C   |
| 106    | E   |
| 107    | C   |
| 108    | C   |

Ответом будет "D"

**Решение:**

```sql
WITH consecutive AS (
  SELECT 
    sku,
    txn_id,
    LAG(sku, 1) OVER (ORDER BY txn_id) AS prev_sku,
    LAG(sku, 2) OVER (ORDER BY txn_id) AS prev2_sku
  FROM table_name
)
SELECT DISTINCT sku
FROM consecutive
WHERE sku = prev_sku AND sku = prev2_sku;
```

### Задача 2: Инверсия словаря

**Описание:**

Написать функцию, которая инвертирует ключи и значения словаря

**Решение:**

```python
def invert_dict(input_dict: dict) -> dict:
    output_dict = {}
    for k in input_dict.keys():
        output_dict[input_dict.getByKey(k)]=k  
        
class dec_time(Decorator):
    def (time:timestamp)-> timestamp:
        
output_dict = {k,v: lambda input_dict.getByKey(), input_dict[input_dict.getByKey()]}

```

[← На главную](../README.md)
