[← На главную](../README.md)

# 🏢 ДИТ

Вопросы с собеседований в ДИТ (Data Engineering позиция).

**Стек:** Greenplum, ClickHouse, Spark, SQL, Airflow, Python

---
## 💁‍♂️ Профессиональный опыт


### Вопрос 1: Как оптимизировали запросы в Greenplum? Какие были объемы данных? Сколько времени выиграли?

### Вопрос 2: Когда была обработка данных?

### Вопрос 3: Какие процессы были связаны с ClickHouse, что хранили в кликхаусе?

## 📖 Теория

### Вопрос 1: Как добиться отображения данных в near real-time с помощью ClickHouse?

**Ответ:**

Использовать:
- **Kafka таблицы** — для прямого подключения к stream'ам
- **Materialized View** — для автоматической обработки входящих данных
- **ReplicatedMergeTree** — для высокой доступности
- Минимальный интервал flush в настройках (flush_interval)
- Streaming INSERT вместо batch обработки

### Вопрос 2: Какие подходы вы знаете для борьбы с дублями в ClickHouse?

**Ответ:**

- **ReplacingMergeTree** — автоматически заменяет старые версии записей
- **СollapsingMergeTree** — автоматически заменяет старые версии записей
- **SummingMergeTree/AggregatingMergeTree** — для агрегаций
- **DISTINCT** при SELECT для удаления дублей на лету
- **Deduplicate block** — в настройках обработки INSERT
- Использовать поле версии (version) для управления дублями

---

### Вопрос 3: Как спроектировать систему сбора логов с 10 000 серверов?

**Ответ:**

**Архитектура:**
```
Серверы → Логирующие агенты (Fluentd/Logstash) → Kafka → 
Spark/Flink → ClickHouse → Grafana/Kibana
```

**Ключевые моменты:**
- 1 partition на сервер в Kafka
- 100+ executor'ы в Spark
- Batch размер ~1GB
- Партиционирование по времени (hourly/daily)
- Separate таблицы для raw логов и агрегаций

---

### Вопрос 4: Что такое индексы, как работают, зачем нужны?

**Ответ:**

**Что такое:** Структура данных для быстрого поиска записей (O(log n) вместо O(n)).

**Типы:**
- **B-Tree** — универсальный (range queries)
- **Hash** — только точное совпадение
- **Bitmap** — для категоричных данных
- **Full-text** — для текстового поиска

**Когда использовать:**
- WHERE, JOIN, ORDER BY условия
- На колонках с высокой кардинальностью

**Минусы:**
- Замедляют INSERT/UPDATE/DELETE
- Требуют дополнительное место на диске

---

### Вопрос 5: Какие способы избавиться от дублей на SQL?

**Ответ:**

1. **ROW_NUMBER()** с DELETE/WHERE условием
2. **DISTINCT** для SELECT
3. **GROUP BY** с MIN/MAX
4. **Window function** (RANK, DENSE_RANK)
5. **NOT EXISTS** для удаления конкурирующих записей
6. **CREATE TABLE AS** с DISTINCT

---

### Вопрос 6: Как бороться с перекосом данных в Greenplum и Spark?

**Ответ:**

**Greenplum:**
- Выбрать правильный DISTRIBUTED BY ключ
- DISTRIBUTED RANDOMLY если ключ сам скошен
- Проверить распределение: `SELECT gp_segment_id, COUNT(*) FROM table GROUP BY gp_segment_id`

**Spark:**
- Использовать `repartition()` с выбранным ключом
- Добавить **salt** (случайное число) к ключу перед join
- Broadcast join для маленьких таблиц
- Более высокое количество partitions

---

### Вопрос 7: В чем разница между DELETE и TRUNCATE?

**Ответ:**

| Операция | DELETE | TRUNCATE |
|----------|--------|----------|
| WHERE | ✅ Да | ❌ Нет |
| Скорость | Медленнее | Очень быстро |
| ROLLBACK | ✅ Да | ❌ Часто нет |
| Место на диске | Требует VACUUM | Освобождает сразу |
| Логирование | Полное | Минимальное |

---

### Вопрос 8: Как зачистить данные с диска при DELETE?

**Ответ:**

**PostgreSQL/Greenplum:**
```sql
VACUUM FULL orders;              -- Полная чистка
VACUUM ANALYZE orders;           -- Чистка + анализ статистики
REINDEX TABLE orders;            -- Пересоздать индексы
```

**ClickHouse:**
```sql
OPTIMIZE TABLE orders;           -- Автоматическая оптимизация
ALTER TABLE orders DELETE WHERE year < 2020;  -- Удаление с оптимизацией
```

---

### Вопрос 9: Какие типы физических JOIN вы знаете и в чем разница?

**Ответ:**

**1. Hash Join**
- Строит хеш-таблицу из меньшей таблицы
- Сложность: O(n + m)
- Используется для больших таблиц

**2. Sort Merge Join**
- Сортирует обе таблицы, затем объединяет
- Сложность: O(n log n + m log m)
- Хорош для отсортированных данных

**3. Nested Loop Join**
- Для каждой строки внешней проходит по внутренней
- Сложность: O(n * m)
- Только для маленьких таблиц (broadcast)

---

### Вопрос 10: В каком случае будем использовать каждый из JOIN?

**Ответ:**

- **Hash Join** — обе таблицы большие, неотсортированы (стандартный выбор)
- **Sort Merge Join** — таблицы уже отсортированы или нужен sorted output
- **Nested Loop Join** — одна таблица очень маленькая (broadcast scenario)

---

## 🗄️ ClickHouse (теория и практика)

### Вопрос 11: Что такое ключ шардирования и как его выбрать?

**Ответ:**

**Ключ шардирования** — это колонка(ы), по которой распределяются данные между узлами кластера. На основе хеша этого ключа определяется, на какой шард попадает запись.

**Как выбрать:**
1. **Высокая кардинальность** — ключ должен иметь много уникальных значений (client_id, user_id, лучше чем country)
2. **Равномерное распределение** — ключ должен распределяться равномерно по шардам
3. **Часто используется в фильтрах** — ключ, по которому часто делаются WHERE условия
4. **Минимизация shuffle** — выбирайте ключ так, чтобы минимизировать перемещение данных между шардами

**Примеры:**
```sql
-- Хороший выбор (равномерное распределение)
DISTRIBUTED BY (client_id)

-- Плохой выбор (неравномерное - страна имеет мало уникальных значений)
DISTRIBUTED BY (country)
```

---

### Вопрос 12: Что такое перекос данных?

**Ответ:**

**Перекос данных (data skew)** — это ситуация, когда данные неравномерно распределены по шардам/партициям. Один шард получает намного больше данных, чем другие.

**Последствия:**
- Одна машина работает на 100%, остальные на 10% (узкое место)
- Slow queries — ждём медленнейшего шарда
- Неэффективное использование ресурсов
- Out of Memory на переполненном шарде

**Причины:**
- Плохой выбор ключа шардирования (много NULL'ов, мало уникальных значений)
- Зависимость от внешних факторов (географическая концентрация пользователей)
- Горячие ключи (популярные значения)

---

### Вопрос 13: Почему не всегда используют случайное шардирование? Какие особенности в работе случайного шардирования?

**Ответ:**

**Случайное шардирование (DISTRIBUTED RANDOMLY):**

**Преимущества:**
- Идеальное распределение при плохих данных
- Избегаем горячих ключей

**Недостатки:**
- **Shuffle на каждом JOIN** — если нет общего ключа шардирования, данные надо перемешивать
- **Невозможна co-location обработка** — JOIN на одном узле без сетевой передачи
- **Медленнее чем правильный ключ** — network I/O стоит дорого
- **Сложнее отлаживать** — непредсказуемое распределение

**Когда использовать:**
```sql
-- Если ключ совершенно скошен и ничего не помогает
DISTRIBUTED RANDOMLY

-- Обычно лучше выбрать хороший ключ
DISTRIBUTED BY (client_id)
```

---

### Вопрос 14: Зачем шардировать по конкретному полю?

**Ответ:**

**Основные причины:**

1. **Co-location** — данные, которые часто JOINяются, хранятся на одном узле → быстрые JOIN без shuffle
2. **Минимизация сетевых операций** — shuffle стоит дорого, правильный ключ его уменьшает
3. **Лучший parallelism** — каждый узел может обрабатывать свои данные независимо
4. **Предсказуемость** — зная ключ, мы знаем где лежит конкретная запись
5. **Optimization** — оптимизатор может использовать это знание для быстрых запросов

**Пример:**
```sql
-- Если часто JOIN по client_id, шардируем по нему
DISTRIBUTED BY (client_id)

-- Тогда запрос будет быстрый (co-located JOIN)
SELECT * FROM orders o
JOIN clients c ON o.client_id = c.client_id
WHERE c.country = 'USA'
```

---

### Вопрос 15: Для чего нужно шардировать данные?

**Ответ:**

**Основные цели шардирования:**

1. **Масштабируемость** — данные не помещаются на одну машину
2. **Параллелизм** — запросы выполняются параллельно на разных узлах
3. **Высокая доступность** — если один узел упадёт, остальные продолжают работать
4. **Балансировка нагрузки** — распределяем нагрузку между машинами
5. **Снижение latency** — меньше данных на один узел = быстрее поиск

**Компромиссы:**
- Complexity — сложнее архитектура и отладка
- Network I/O — shuffle операции требуют передачи данных по сети
- Консистентность — может быть сложнее гарантировать консистентность

---

### Вопрос 16: Что такое мутация?

**Ответ:**

**Мутация** — это асинхронный процесс изменения (UPDATE/DELETE) данных в ClickHouse. В отличие от синхронных операций, мутация выполняется в фоне и может занять время.

**Особенности:**
- **Асинхронная** — операция returns сразу, но данные меняются потом
- **На уровне части (part)** — затрагивает целые части, не отдельные строки
- **Настраивается mutate_sync** — может ждать завершения на всех репликах
- **Может быть дорогая** — если затрагивает много данных

**Примеры:**
```sql
-- Мутация (асинхронная)
ALTER TABLE orders DELETE WHERE year < 2020;

-- Проверить статус
SELECT mutation_id, command, create_time, parts_to_do 
FROM system.mutations 
WHERE table = 'orders'
```

---

### Вопрос 17: Как сделать принудительную мутацию?

**Ответ:**

**Методы принудительного ускорения мутации:**

1. **OPTIMIZE после DELETE**
```sql
ALTER TABLE orders DELETE WHERE year < 2020;
OPTIMIZE TABLE orders FINAL;  -- Принудительно мержить части с мутацией
```

2. **mutations_sync = 2 (для реплик)**
```sql
SET mutations_sync = 2;  -- Ждет завершения на всех репликах
ALTER TABLE orders DELETE WHERE year < 2020;
```

3. **mutations_sync = 1 (локально)**
```sql
SET mutations_sync = 1;  -- Ждет завершения на текущей реплике
ALTER TABLE orders DELETE WHERE year < 2020;
```

4. **Мониторинг мутаций**
```sql
-- Проверить активные мутации
SELECT * FROM system.mutations WHERE table = 'orders' AND is_done = 0;

-- Дождаться завершения
SELECT count(*) FROM system.mutations WHERE table = 'orders' AND is_done = 0;
```

---

### Вопрос 18: Чем плохи частые мутации?

**Ответ:**

**Проблемы с частыми мутациями:**

1. **Производительность запросов** — мутации мержат части, что замораживает SELECT'ы
2. **Использование дискового пространства** — каждая мутация создаёт новые части
3. **Задержки** — асинхронные мутации могут накапливаться в очереди
4. **Проблемы с репликацией** — если много мутаций, реплики отстают
5. **Логирование** — каждая мутация логируется и занимает память

**Рекомендации:**
- Батчировать удаления (удалять по дням, а не по часам)
- Использовать ReplacingMergeTree вместо DELETE
- Планировать мутации на ночное время
- Мониторить систему.mutations

---

### Вопрос 19: Что такое матвью (Materialized View) в ClickHouse? Чем они отличаются от PostgreSQL матвью?

**Ответ:**

**ClickHouse Materialized View:**
```sql
CREATE MATERIALIZED VIEW mv_daily AS
SELECT toDate(created_at) as date, COUNT(*) as cnt
FROM events
GROUP BY date;
```

**Отличия от PostgreSQL:**

| Параметр | PostgreSQL MatView | ClickHouse MatView |
|----------|---|---|
| Хранение данных | Физически хранит результат | Хранит в целевой таблице |
| Обновление | Требует явное `REFRESH` | Автоматическое при INSERT в source |
| Target таблица | Нет встроенной | Есть (можно указать INTO) |
| Реактивность | Manual refresh | Automatic streaming |
| Использование | Кеширование запросов | Real-time агрегация |

**Пример с целевой таблицей:**
```sql
CREATE TABLE daily_stats (date Date, cnt UInt64) ENGINE = SummingMergeTree()
ORDER BY date;

CREATE MATERIALIZED VIEW mv_daily TO daily_stats AS
SELECT toDate(created_at) as date, COUNT(*) as cnt
FROM events
GROUP BY date;
```

---

### Вопрос 20: Какие есть движки в ClickHouse? С какими работал?

**Ответ:**

**Основные движки ClickHouse:**

1. **MergeTree семейство** (для OLAP)
   - **MergeTree** — основной, оптимизирован для OLAP
   - **ReplicatedMergeTree** — MergeTree с репликацией
   - **ReplacingMergeTree** — для обновлений (версионирование)
   - **SummingMergeTree** — для агрегаций
   - **AggregatingMergeTree** — для pre-aggrегированных данных
   - **CollapsingMergeTree** — для пар insert/delete

2. **Специальные движки**
   - **Kafka** — для потоковой обработки из Kafka
   - **URL** — данные из HTTP/S URL
   - **JDBC/ODBC** — подключение к внешним БД
   - **MySQL** — прямое чтение из MySQL

3. **Временные/Development**
   - **Memory** — в оперативной памяти
   - **Log** — простой append-only формат
   - **Null** — для тестирования (игнорирует данные)
   - **Buffer** — буффер перед основной таблицей

**Какие использовал:**
- MergeTree (основная таблица)
- ReplicatedMergeTree (распределённая система)
- Kafka (real-time обработка)
- ReplacingMergeTree (обновления)

---

### Вопрос 21: Движки Kafka и URL - опыт использования?

**Ответ:**

**Kafka движок:**
```sql
CREATE TABLE events_kafka (
    id UInt64,
    event_type String,
    timestamp DateTime
) ENGINE = Kafka()
SETTINGS 
    kafka_broker_list = 'localhost:9092',
    kafka_topic_list = 'events',
    kafka_group_id = 'ch_group',
    kafka_format = 'JSONEachRow';

-- Обычно подписываем через Materialized View
CREATE MATERIALIZED VIEW events_mv TO events_table AS
SELECT * FROM events_kafka;
```

**URL движок:**
```sql
CREATE TABLE external_data (
    id UInt32,
    value String
) ENGINE = URL('https://api.example.com/data?format=JSONEachRow', 'JSONEachRow');

-- SELECT с URL выполняет запрос в реальном времени
SELECT * FROM external_data;
```

**Опыт:**
- Kafka: для streaming ETL (real-time загрузка логов)
- URL: редко используется (стоит дорого на production)

---

### Вопрос 22: Есть матвью/external словарь и она не пополняется. Куда залезть чтобы понять что пошло не так?

**Ответ:**

**Места для отладки:**

1. **system.mutations** — если мутация зависла
```sql
SELECT * FROM system.mutations WHERE table = 'my_mv' AND is_done = 0;
```

2. **system.processes** — активные запросы (зависшие)
```sql
SELECT query, memory_usage, elapsed 
FROM system.processes 
WHERE query LIKE '%INSERT INTO my_mv%';
```

3. **Логи ClickHouse** (обычно /var/log/clickhouse-server/clickhouse-server.log)
```bash
tail -100 /var/log/clickhouse-server/clickhouse-server.log | grep ERROR
```

4. **Статус матвью и её source таблицы**
```sql
SELECT * FROM system.tables WHERE name = 'my_mv';
SELECT * FROM system.tables WHERE name = 'source_table';
```

5. **Для Kafka таблиц** — проверить consumer group
```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group my_group --describe
```

6. **Проверить количество строк в source**
```sql
SELECT count(*) FROM source_table;
SELECT count(*) FROM my_mv;
```

---

### Вопрос 23: Как дебажить в ClickHouse?

**Ответ:**

**Методы отладки:**

1. **Логирование с помощью SELECT**
```sql
-- Проверить сколько строк попадает в каждый этап
SELECT count() FROM source;
SELECT count() FROM intermediate_view;
SELECT count() FROM final_mv;
```

2. **system.query_log** — логирование запросов
```sql
SELECT query, read_rows, written_rows, query_duration_ms 
FROM system.query_log 
WHERE query_start_time > now() - interval 1 day
ORDER BY query_start_time DESC;
```

3. **EXPLAIN для анализа плана**
```sql
EXPLAIN SELECT * FROM table WHERE id = 1;
```

4. **Трассировка мутаций**
```sql
SELECT * FROM system.mutations WHERE table = 'my_table';
```

5. **Проверка ошибок в настройках**
```sql
SHOW CREATE TABLE my_table;
```

6. **Тестирование на маленьких данных**
```sql
-- Сначала проверить на LIMIT
SELECT * FROM my_mv LIMIT 10;
```

---

### Вопрос 24: Какие фоновые процессы есть в ClickHouse?

**Ответ:**

**Основные фоновые процессы:**

1. **Merges** — объединение частей (parts) данных
   - Автоматическое для оптимизации
   - Можно контролировать параметрами

2. **Mutations** — применение DELETE/UPDATE
   - Асинхронные
   - Выполняются в фоне

3. **Replication** — синхронизация между репликами (если ReplicatedMergeTree)
   - Leader-based
   - Может отставать

4. **TTL** — удаление старых данных (если задано)
   - Автоматическое удаление
   - Освобождает место

5. **Distributed queries** — обработка запросов на координаторе
   - Сбор данных со всех шардов
   - Может быть узким местом

**Мониторинг:**
```sql
-- Активные мутации
SELECT * FROM system.mutations WHERE is_done = 0;

-- Процессы merges
SELECT * FROM system.merges;

-- Общие статистики
SELECT * FROM system.replication_queue;
```

---

### Вопрос 25: Где смотреть логи в ClickHouse?

**Ответ:**

**Основные места логов:**

1. **Главный лог сервера** (обычно)
```bash
/var/log/clickhouse-server/clickhouse-server.log
```

2. **Стандартный output (foreground)**
```bash
clickhouse-server --config-file=/etc/clickhouse-server/config.xml
```

3. **Системные таблицы** (удобнее всего)
```sql
-- Логи запросов
SELECT * FROM system.query_log LIMIT 10;

-- Логи крашей
SELECT * FROM system.query_thread_log LIMIT 10;

-- Логи текстовые
SELECT * FROM system.text_log LIMIT 10;
```

4. **Уровень логирования**
```xml
<!-- В config.xml -->
<clickhouse>
    <logger>
        <level>information</level>  <!-- trace, debug, information, warning, error -->
        <log>/var/log/clickhouse-server/clickhouse-server.log</log>
    </logger>
</clickhouse>
```

5. **Фильтрация в системных таблицах**
```sql
-- Ошибки за последний день
SELECT * FROM system.query_log 
WHERE event_date >= today() - 1 
  AND type = 'QueryFinish' 
  AND exception_code != 0;
```

---

### Вопрос 26: Как можно понять по EXPLAIN что данные собрались на шардах и вернулись на ноду инициатор?

**Ответ:**

**Признаки в EXPLAIN:**

```sql
EXPLAIN SELECT * FROM distributed_table WHERE id = 1;
```

**Признаки распределённого запроса:**

1. **Есть Remote план** — данные передаются по сети
```
Expression (проектирование)
└─ Remote (признак распределённого запроса!)
   └─ ReadFromMergeTree
```

2. **Есть Gather** — сбор результатов с шардов на координатор
```
Expression
└─ Gather (сбор со всех шардов)
   └─ Remote
      └─ ReadFromMergeTree
```

3. **Количество потоков** — может быть > 1 если параллельно с разных шардов
```
Expression (Expression)
└─ Remote (Expression)
```

**Пример хорошего плана (co-located JOIN):**
```sql
EXPLAIN SELECT * FROM distributed_table WHERE shard_key = 1;
-- Не будет Remote, данные на одном шарде
```

**Пример плохого плана (shuffle):**
```sql
EXPLAIN SELECT * FROM t1
JOIN t2 ON t1.id = t2.id;  -- разные ключи шардирования
-- Будет много Remote операций (shuffle)
```

---

## 🔄 Airflow (теория и практика)

### Вопрос 27: Как связать даги в один pipeline?

**Ответ:**

**Способы связывания DAG'ов:**

1. **ExternalTaskSensor** — ждём завершения другого DAG'а
```python
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

# DAG 1: source_dag
with DAG('source_dag', default_args=default_args) as dag1:
    task1 = BashOperator(task_id='task1', bash_command='echo "done"')

# DAG 2: dependent_dag ждёт source_dag
with DAG('dependent_dag', default_args=default_args) as dag2:
    wait_source = ExternalTaskSensor(
        task_id='wait_source',
        external_dag_id='source_dag',
        external_task_id='task1',
        poke_interval=60  # проверять каждые 60 сек
    )
    task2 = BashOperator(
        task_id='task2',
        bash_command='echo "executing after task1"',
        trigger_rule='all_success'
    )
    wait_source >> task2
```

2. **TriggerDagRunOperator** — запустить другой DAG
```python
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

with DAG('parent_dag') as dag:
    trigger_child = TriggerDagRunOperator(
        task_id='trigger_child',
        trigger_dag_id='child_dag',
        wait_for_completion=True
    )
```

3. **SubDagOperator** — встроить DAG в DAG (deprecated)
```python
# Не рекомендуется в новых версиях Airflow
```

---

### Вопрос 28: Что такое воркеры?

**Ответ:**

**Воркеры (workers)** — это процессы/машины, которые фактически выполняют таски DAG'а. Они получают задачи от Scheduler'а и выполняют их.

**Архитектура:**
```
WebServer (UI)
    ↓
Scheduler (распределение задач)
    ↓
Queue (очередь задач)
    ↓
Worker 1, Worker 2, Worker 3, ... (выполнение)
```

**Типы воркеров:**

1. **LocalExecutor** — воркеры на локальной машине (только для dev)
   - Один процесс, все таски последовательно
   - Простая настройка, медленная

2. **CeleryExecutor** — воркеры на разных машинах (production)
   - Распределённые воркеры
   - Требует Message Broker (RabbitMQ, Redis)
   - Масштабируемо

3. **KubernetesExecutor** — воркеры в Kubernetes подах

**Количество воркеров:** влияет на parallelism (сколько задач одновременно)

---

### Вопрос 29: Как отпустить воркер в Airflow?

**Ответ:**

**Отпускание (graceful shutdown) воркера:**

1. **Graceful shutdown** — завершить выполняющиеся таски перед остановкой
```bash
# Отправить SIGTERM сигнал
kill -TERM <worker_pid>

# Воркер завершит текущие таски и выключится
```

2. **Через Celery (если CeleryExecutor)**
```bash
# Отправить graceful shutdown сигнал
celery -A airflow.executors.celery_executor worker shutdown

# Или через управление воркерами
celery inspect active  # просмотр активных задач
celery control shutdown  # shutdown всех воркеров
```

3. **Через systemd (если запущено как сервис)**
```bash
systemctl stop airflow-worker  # graceful stop
systemctl kill -TERM airflow-worker  # SIGTERM
```

4. **Проверка статуса**
```bash
ps aux | grep airflow-worker  # проверить PID
celery inspect active  # активные таски
```

**Best practice:**
- Используйте graceful shutdown
- Дайте время на завершение текущих задач
- Перенесите критичные таски на другие воркеры перед остановкой

---

### Вопрос 30: Какие есть и что такое экзекьюторы в Airflow?

**Ответ:**

**Экзекьюторы (executors)** — компоненты Airflow'а, которые определяют как и где выполняются таски.

**Основные типы:**

1. **LocalExecutor** (default)
```python
# Все таски на локальной машине последовательно
executor = LocalExecutor
parallelism = 4  # макс 4 параллельных
```

2. **SequentialExecutor** (самый медленный)
```python
# Один таск за раз, последовательно
executor = SequentialExecutor
```

3. **CeleryExecutor** (production)
```python
executor = CeleryExecutor
# Требует: RabbitMQ/Redis, Celery workers
# Распределённое выполнение
```

4. **KubernetesExecutor** (современный)
```python
executor = KubernetesExecutor
# Каждый таск в отдельном K8s поде
# Хорошо для микросервисов
```

5. **DebugExecutor** (development)
```python
# Для отладки в IDE
executor = DebugExecutor
```

**Выбор:**

| Случай | Экзекьютор |
|--------|-----------|
| Development (локально) | LocalExecutor |
| Маленький production | LocalExecutor + parallelism=4-8 |
| Распределённый production | CeleryExecutor |
| Cloud/Kubernetes | KubernetesExecutor |
| Отладка в IDE | DebugExecutor |

---

### Вопрос 31: Чем отличается локальный экзекьютор от CeleryExecutor?

**Ответ:**

| Параметр | LocalExecutor | CeleryExecutor |
|----------|---|---|
| **Вычисления** | На одной машине | На разных машинах |
| **Масштабируемость** | Ограничена мощностью одной машины | Легко добавить воркеры |
| **Сложность** | Простая конфигурация | Требует Message Broker |
| **Отказоустойчивость** | Если машина упадёт - всё упадёт | Другие воркеры продолжат работу |
| **Cost** | Дешево (одна машина) | Дороже (много машин) |
| **Latency** | Низкая (локально) | Высокая (сеть между воркерами) |
| **Parallelism** | Ограничен CPU/RAM одной машины | Неограничен (добавляй воркеры) |
| **Monitoring** | Базовый | Через Flower/Celery tools |
| **Рекомендация** | Dev/staging до 1000 DAG'ов | Production с 100+ DAG'ов |

**Пример конфига LocalExecutor:**
```ini
[core]
executor = LocalExecutor
parallelism = 8
max_active_tasks_per_dag = 4
```

**Пример конфига CeleryExecutor:**
```ini
[core]
executor = CeleryExecutor
broker_url = redis://localhost:6379/0
result_backend = db+postgresql://user:pass@localhost/airflow
```

---

### Вопрос 32: Как сделать чтобы следующий инстанс не запускался если предыдущий упал?

**Ответ:**

**Способы управления зависимостями при ошибках:**

1. **trigger_rule = 'all_success'** (default)
```python
from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

with DAG('my_dag') as dag:
    task1 = BashOperator(task_id='task1', bash_command='exit 1')  # fail
    task2 = BashOperator(
        task_id='task2',
        bash_command='echo ok',
        trigger_rule=TriggerRule.ALL_SUCCESS  # не запустится
    )
    task1 >> task2
```

2. **trigger_rule = 'none_failed'** (если какие-то успешны)
```python
task2 = BashOperator(
    task_id='task2',
    bash_command='echo ok',
    trigger_rule=TriggerRule.NONE_FAILED  # запустится если нет FAILED
)
```

3. **trigger_rule = 'none_failed_min_one_success'**
```python
task2 = BashOperator(
    task_id='task2',
    bash_command='echo ok',
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS  # min 1 success
)
```

4. **ExternalTaskSensor с проверкой статуса**
```python
from airflow.sensors.external_task import ExternalTaskSensor

wait_task = ExternalTaskSensor(
    task_id='wait_prev_dag',
    external_dag_id='previous_dag',
    external_task_id='last_task',
    allowed_states=['success'],  # только success!
    failed_states=['failed', 'upstream_failed']
)
```

5. **Конфигурация DAG уровня (max_active_runs=1)**
```python
with DAG(
    'my_dag',
    max_active_runs=1,  # один запуск одновременно
    catchup=False,      # не стартовать старые даты
    default_args={'retries': 2}  # retry несколько раз
) as dag:
    pass
```

---

### Вопрос 33: Как ограничить кол-во инстансов в DAG'е Airflow?

**Ответ:**

**Ограничение одновременных инстансов DAG'а:**

1. **max_active_runs** — макс одновременных запусков DAG'а
```python
with DAG(
    'my_dag',
    max_active_runs=1,  # только один запуск одновременно
    schedule_interval='@daily'
) as dag:
    pass
```

2. **max_active_tasks_per_dag** — макс одновременных задач в одном DAG run
```ini
# airflow.cfg
[core]
max_active_tasks_per_dag = 4  # в один момент макс 4 таска
```

3. **pool** — ресурсный пул для задач
```python
with DAG('my_dag') as dag:
    task1 = BashOperator(
        task_id='task1',
        bash_command='echo "high priority"',
        pool='default',  # использовать default пул
        pool_slots=2  # занимает 2 слота пула
    )
    task2 = BashOperator(
        task_id='task2',
        bash_command='echo ok',
        pool='default',
        pool_slots=1
    )
    # Если в пуле 2 слота, task1 и task2 не пойдут одновременно
```

4. **priority_weight** для приоритизации
```python
task1 = BashOperator(
    task_id='critical_task',
    bash_command='echo critical',
    priority_weight=100  # выполнить в первую очередь
)
task2 = BashOperator(
    task_id='normal_task',
    bash_command='echo normal',
    priority_weight=1
)
```

**Рекомендуемая конфигурация:**
```ini
[core]
parallelism = 32  # макс одновременных задач на всех DAG'ах
max_active_tasks_per_dag = 4  # макс на один DAG
max_active_runs = 1  # один запуск DAG'а одновременно
```

---

## 🐍 Python

### Вопрос 34: Что такое контекстный менеджер?

**Ответ:**

**Контекстный менеджер** — это объект в Python, который определяет что происходит при входе в блок `with` и выходе из него. Используется для управления ресурсами (файлы, соединения БД, блокировки).

**Синтаксис:**
```python
with контекстный_менеджер as переменная:
    # код внутри блока
    pass
# после выхода - автоматическая очистка
```

**Встроенные примеры:**

1. **Работа с файлами** (самый частый случай)
```python
# Без контекстного менеджера (плохо)
f = open('file.txt', 'r')
try:
    data = f.read()
finally:
    f.close()  # может не выполниться если ошибка

# С контекстным менеджером (хорошо)
with open('file.txt', 'r') as f:
    data = f.read()
# файл автоматически закроется
```

2. **Блокировки (threading)**
```python
import threading

lock = threading.Lock()

# Плохо
lock.acquire()
try:
    # код
finally:
    lock.release()

# Хорошо
with lock:
    # код
    pass
```

3. **Подключение к БД**
```python
import sqlite3

# Плохо
conn = sqlite3.connect(':memory:')
cursor = conn.cursor()
cursor.execute('SELECT * FROM users')
conn.close()

# Хорошо
with sqlite3.connect(':memory:') as conn:
    cursor = conn.cursor()
    cursor.execute('SELECT * FROM users')
    # автоматически commit/rollback и close
```

**Как создать свой контекстный менеджер:**

1. **Через класс с __enter__ и __exit__**
```python
class DatabaseConnection:
    def __init__(self, db_url):
        self.db_url = db_url
        self.conn = None
    
    def __enter__(self):
        print("Открываем соединение...")
        self.conn = connect(self.db_url)
        return self.conn  # это будет `as` переменная
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        print("Закрываем соединение...")
        if self.conn:
            self.conn.close()
        return False  # не подавлять исключения

# Использование
with DatabaseConnection('postgres://localhost/db') as conn:
    cursor = conn.cursor()
    cursor.execute('SELECT * FROM users')
```

2. **Через декоратор @contextmanager**
```python
from contextlib import contextmanager

@contextmanager
def open_database(db_url):
    print("Открываем БД...")
    conn = connect(db_url)
    try:
        yield conn  # передаём ресурс
    finally:
        print("Закрываем БД...")
        conn.close()

# Использование
with open_database('postgres://localhost/db') as conn:
    cursor = conn.cursor()
```

**Параметры __exit__:**
- `exc_type` — тип исключения (если произошло)
- `exc_val` — значение исключения
- `exc_tb` — traceback

```python
def __exit__(self, exc_type, exc_val, exc_tb):
    if exc_type is not None:
        print(f"Ошибка: {exc_type.__name__}: {exc_val}")
        return False  # не подавлять исключение
    return True  # или False для передачи ошибки
```

**Преимущества:**
- ✅ Автоматическая очистка ресурсов
- ✅ Чистый и читаемый код
- ✅ Обработка ошибок (даже если исключение)
- ✅ Гарантированное выполнение __exit__

---

[← На главную](../README.md)
