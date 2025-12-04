# 🔧 Техничка

Вопросы с собеседований в Техничка.

**Стек:** Spark, Big Data, ETL, Airflow, Hadoop

---

## 📖 Теория

### Вопрос 1: Архитектура Spark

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

### Вопрос 2: Трансформации vs Действия

- **Трансформация** - возвращает новый RDD/DataFrame (map, filter, join)
- **Действие** - выполняет вычисление и возвращает результат (collect, save, count)

### Вопрос 3: SparkSQLShufflePartitions

```python
spark.conf.set("spark.sql.shuffle.partitions", "500")
# По умолчанию: 200
# Увеличивай если:
#   - Слишком много памяти используется на partition
#   - Нужно параллелизировать
```

### Вопрос 4: HDFS компоненты

- **NameNode** - управление метаданными
- **DataNode** - хранение данных
- **Secondary NameNode** - восстановление NameNode

---

## 💻 Практика

### Задача 1: GROUP BY механика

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

---

### Задача 2: Парткет и жизненный путь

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

---

### Задача 3: Распараллеливание загрузки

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

---

### Задача 4: Идемпотентность в ClickHouse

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

---

### Задача 5: Чтение из Kafka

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

---

### Задача 6: Cache vs Persist

```python
# cache() - хранит в памяти (MEMORY_ONLY)
df.cache()

# persist() - с опциями
df.persist(StorageLevel.MEMORY_AND_DISK)

# Разница:
# cache() = persist(MEMORY_ONLY)
# Если мало памяти -> persist(MEMORY_AND_DISK)
# Для экономии: persist(MEMORY_ONLY_2)  # 2 репликы
```

---

### Задача 7: Broadcast Join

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

---

### Задача 8: Ограничения Broadcast Join

- Размер маленькой таблицы < `spark.sql.autoBroadcastJoinThreshold` (10GB по умолчанию)
- Не работает с coalesce (нужна repartition)
- Не все операции поддерживают broadcast

---

[← Вернуться в README](../README.md)
