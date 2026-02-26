[← На главную](../README.md)

# 💳 Т-Банк

Вопросы с собеседований в Т-Банк (3 этап).

**Стек:** Data Engineering, ETL/ELT, Data Lake, Data Vault, Greenplum, Spark, Flink, Kafka

---

## 💁‍♂️ Профессиональный опыт

### Вопрос 1: Расскажите про свой опыт. С каким стеком работали? Какие задачи решали?

### Вопрос 2: Какая архитектура проекта, в котором вы работаете?

### Вопрос 3: Как укладываются данные в Data Lake у вас? С чем работали?

### Вопрос 4: Если вы читаете из боевой базы и для вас эта нагрузка небольшая, но для базы-источника это большая нагрузка, что можно сделать?

**Ответ:**

**Варианты снижения нагрузки на источник:**

1. **Временные окна загрузки**
   - Загружать в непиковые часы (ночью, выходные)
   - Согласовать maintenance window

2. **Инкрементальная загрузка**
   - Читать только новые/изменённые записи (по timestamp, id)
   - Избегать полной перезагрузки таблиц

3. **Реплика для чтения**
   - Читать из read-replica, а не из master
   - Снижает нагрузку на production БД

4. **CDC (Change Data Capture)**
   - Debezium, Maxwell для стриминга изменений
   - Минимальная нагрузка на источник

5. **Кэширование/Staging**
   - Промежуточная копия в staging area
   - Последующие запросы к staging, не к источнику

6. **Throttling (ограничение скорости)**
   - Batch size меньше, больше пауз между батчами
   - Параллелизм ниже

7. **Индексы на стороне источника**
   - Убедиться что query оптимизированы
   - Добавить индексы для фильтрации

8. **Snapshot из бэкапа**
   - Восстановить snapshot на отдельном сервере
   - Читать из snapshot

---

### Вопрос 5: Работали ли с Flink, Nifi, Kafka?

### Вопрос 6: Как вы будете перекладывать данные с источника, где нет уникального поля?

**Варианты решения:**

1. **Добавить сурогатный ключ**
   - Генерировать уникальный id при загрузке
   - Hash от комбинации полей: `MD5(col1 || col2 || col3)`

2. **Composite key (составной ключ)**
   - Использовать комбинацию полей как ключ
   - Например: `(user_id, order_id, product_id)`

3. **Full reload (полная перезагрузка)**
   - Удалить всё, загрузить заново
   - Подходит для малых таблиц

4. **Snapshot с timestamp**
   - Добавить поле `loaded_at TIMESTAMP`
   - Хранить снимки данных на конкретный момент

5. **Row number/Hash**
   - `ROW_NUMBER() OVER (ORDER BY col1, col2)` как временный id
   - Или hash от всех полей строки

**Пример с hash:**
```sql
SELECT 
    MD5(CONCAT(col1, col2, col3, col4)) as surrogate_key,
    *
FROM source_table;
```

### Вопрос 7: Будете ли вы добавлять сурогатные ключи?

**Зависит от архитектуры:**

**Да, нужны сурогатные ключи если:**
- Нет естественного unique key в источнике
- Data Vault архитектура (обязательно hash keys)
- Нужна независимость от source keys (могут измениться)
- Dimensional modeling (Kimball) — surrogate keys в dimension tables

**Нет, не нужны если:**
- Есть надёжный natural key (user_id, order_id)
- Простая архитектура (staging → target)
- Performance критичен (лишний join на surrogate key)

**Преимущества сурогатных ключей:**
- Независимость от source системы
- Компактность (INT vs VARCHAR)
- Стабильность (source key может измениться)
- Конфиденциальность (скрывают реальные id)

**Недостатки:**
- Дополнительное хранилище
- Лишний join в запросах
- Усложнение ETL

---

## 📖 Теория

### 🏞️ Data Lake

#### Вопрос 1: Как в Data Lake можно забирать данные?

**Ответ:**

**Методы извлечения данных:**

1. **Batch загрузка**
   - Периодическое чтение файлов (HDFS, S3, ADLS)
   - Spark, Hadoop MapReduce, Hive

2. **Stream (потоковая загрузка)**
   - Kafka → Data Lake
   - Kinesis, Event Hubs
   - Flink, Spark Streaming

3. **SQL-подобные запросы**
   - Presto, Athena, BigQuery
   - Запросы к файлам (Parquet, ORC) как к таблицам

4. **Data API/SDK**
   - AWS S3 API, Azure Blob Storage API
   - Python: boto3, pandas

5. **CDC (Change Data Capture)**
   - Debezium → Kafka → Data Lake
   - Только изменённые данные

**Форматы файлов:**
- Parquet, ORC — колоночные (аналитика)
- Avro — строковый (CDC, стриминг)
- JSON, CSV — простые (но медленные)

**Зоны Data Lake:**
- **Raw/Bronze** — сырые данные как есть
- **Processed/Silver** — очищенные, валидированные
- **Curated/Gold** — агрегации, бизнес-логика

---

#### Вопрос 2: Как можно организовать ETL/ELT процесс?

**Ответ:**

**Архитектурные подходы:**

**1. ETL (Extract, Transform, Load):**
```
Source → Airflow/Spark → Transform → DWH
```
- Трансформация ВНЕ хранилища
- Подходит для старых DWH с ограниченными ресурсами

**2. ELT (Extract, Load, Transform):**
```
Source → Load Raw → DWH (Snowflake/BigQuery) → SQL Transform
```
- Трансформация ВНУТРИ хранилища
- Подходит для облачных DWH

**Инструменты оркестрации:**
- **Airflow** — DAG'и, scheduling, retry logic
- **Prefect** — современная альтернатива Airflow
- **dbt** — трансформации SQL в ELT
- **Luigi** — Python pipeline framework

**Компоненты процесса:**
1. **Scheduler** — когда запускать (cron, event-driven)
2. **Orchestrator** — порядок задач, зависимости
3. **Data mover** — копирование данных (Sqoop, Airbyte, Fivetran)
4. **Transformer** — Spark, SQL, Python
5. **Monitor** — логи, алерты, дашборды

**Пример Airflow DAG:**
```python
extract >> validate >> transform >> load >> data_quality_check
```

---

#### Вопрос 3: Как организуется забор данных, когда нельзя полностью перетирать таблицу?

**Ответ:**

**Инкрементальная загрузка (Incremental Load):**

**1. По timestamp (самый популярный)**
```sql
-- Читать только новые записи
SELECT * FROM source_table
WHERE updated_at > '2024-02-20 00:00:00'
   OR created_at > '2024-02-20 00:00:00';
```

**2. По incremental key (id, sequence)**
```sql
-- Читать с последнего загруженного id
SELECT * FROM source_table
WHERE id > :last_loaded_id
ORDER BY id;
```

**3. Watermark pattern**
```python
# Сохранить последний загруженный timestamp
last_watermark = get_from_metadata('last_loaded_timestamp')
new_data = read_from_source(where=f"updated_at > '{last_watermark}'")
load_to_target(new_data)
update_metadata('last_loaded_timestamp', max(new_data['updated_at']))
```

**4. CDC (Change Data Capture)**
- Debezium читает binlog/WAL
- Только INSERT/UPDATE/DELETE события
- Минимальная нагрузка на источник

**5. Soft delete detection**
```sql
-- Для обнаружения удалённых записей
-- Полная загрузка id → сравнение с target
-- Отсутствующие id помечаются как deleted
```

**Merge стратегия (UPSERT):**
```sql
MERGE INTO target t
USING source s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET t.col = s.col, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (id, col, updated_at) VALUES (s.id, s.col, s.updated_at);
```

---

#### Вопрос 4: Как определяется поле для инкрементальной укладки данных?

**Ответ:**

**Типы полей для инкремента:**

**1. Timestamp поля (самое популярное)**
```sql
-- updated_at, modified_date, last_update_time
SELECT * FROM table WHERE updated_at > :last_watermark
```

**Требования:**
- ✅ Обновляется при любом изменении записи
- ✅ Индексировано для быстрого поиска
- ✅ Не NULL
- ⚠️ Часовые пояса согласованы

**2. Автоинкрементный id (sequence, identity)**
```sql
SELECT * FROM table WHERE id > :last_loaded_id ORDER BY id
```

**Требования:**
- ✅ Монотонно возрастает
- ✅ Не перерабатывается (no reuse)
- ⚠️ Не подходит для UPDATE (только INSERT)

**3. Version/Epoch counter**
```sql
-- version_number инкрементится при каждом UPDATE
SELECT * FROM table WHERE version > :last_version
```

**4. Composite key (timestamp + id)**
```sql
SELECT * FROM table 
WHERE (updated_at, id) > (:last_timestamp, :last_id)
ORDER BY updated_at, id
```

**Выбор поля:**

| Сценарий | Рекомендация |
|----------|--------------|
| INSERT only (лог-таблицы) | id или created_at |
| INSERT + UPDATE | updated_at |
| Soft deletes | updated_at + deleted_at |
| Нет timestamp | Комбинация полей или hash |

**Проблемы и решения:**

**Проблема:** Нет подходящего поля
**Решение:** Full reload или CDC

**Проблема:** updated_at не обновляется
**Решение:** Trigger на источнике или hash сравнение

---

#### Вопрос 5: Какие технологии позволяют не использовать инкрементальную загрузку по дополнительному полю при перекладке данных?

**Ответ:**

**Альтернативы инкрементальной загрузке:**

**1. CDC (Change Data Capture) — лучшее решение**
- **Debezium** — читает binlog (MySQL), WAL (PostgreSQL)
- **Maxwell** — MySQL binlog
- **Oracle GoldenGate** — Oracle CDC

**Преимущества:**
- Не нужно поле updated_at
- Захватывает DELETE операции
- Минимальная latency

**2. Database triggers + Queue**
```sql
CREATE TRIGGER after_update
AFTER INSERT OR UPDATE OR DELETE ON source_table
FOR EACH ROW
BEGIN
    INSERT INTO change_queue (table_name, operation, record_id);
END;
```

**3. Log-based replication**
- PostgreSQL: logical replication
- MySQL: binlog replication
- Полная репликация данных

**4. Database Snapshots**
- Периодические snapshot'ы базы
- Сравнение текущего с предыдущим (diff)
- Не нужны timestamp'ы

**5. Event Sourcing**
- Приложение публикует события в Kafka
- DWH подписывается на топики
- Source of truth — event stream

**6. Materialized views с refresh**
- PostgreSQL: REFRESH MATERIALIZED VIEW
- Oracle: Materialized View с fast refresh

---

### 🏗️ Архитектура DWH

#### Вопрос 6: Какие можно выделять слои в хранилище данных?

**Ответ:**

**Типичная слоистая архитектура (Medallion Architecture):**

**1. Raw / Bronze / Staging**
- Сырые данные "как есть" из источников
- Минимальная обработка (копия 1:1)
- Типы: JSON, Avro, Parquet
- Retention: короткий (7-30 дней)

**2. Cleansed / Silver / Core / ODS**
- Очищенные, валидированные данные
- Дедупликация, data quality checks
- Нормализованная структура (3NF)
- Исторические данные (SCD Type 2)

**3. Curated / Gold / Mart / DM**
- Бизнес-слой, витрины данных
- Денормализация (Star/Snowflake schema)
- Агрегации, KPI, метрики
- Оптимизировано для отчётов

**4. Analytics / Consumption**
- Дашборды, ML модели
- BI инструменты (Tableau, Power BI)

**Дополнительные слои:**

**5. Archive**
- Исторические данные (>2 года)
- Холодное хранилище (S3 Glacier)

**6. Sandbox**
- Экспериментальный слой для аналитиков
- Ad-hoc запросы, прототипы

**Пример:**
```
Source → [Raw] → [Core] → [Mart] → [Analytics]
         JSON    3NF      Star      BI Tools
```

---

#### Вопрос 7: Зачем нужен core слой? Что если от него отказаться? Какие плюсы и минусы у этого решения?

**Ответ:**

**Core слой (Cleansed/Silver) — зачем нужен:**

1. **Единая точка истины (Single Source of Truth)**
   - Одна версия cleaned данных
   - Несколько mart'ов строятся из одного core

2. **Data quality**
   - Валидация, дедупликация
   - Исправление ошибок источников

3. **Историчность (SCD Type 2)**
   - Хранение истории изменений
   - Audit trail

4. **Разделение ответственности**
   - Инженеры поддерживают core
   - Аналитики строят mart'ы

**Отказ от core слоя (Raw → Mart напрямую):**

**Плюсы ✅:**
- Меньше ETL шагов (быстрее)
- Меньше хранилища (нет дубликата данных)
- Проще архитектура
- Ниже latency (быстрее до отчётов)

**Минусы ❌:**
- Каждый mart дублирует cleaning логику
- Сложнее поддерживать consistency
- Data quality страдает
- Нет single source of truth
- Труднее аудит и отладка
- Проблемы масштабирования (N mart'ов, N копий логики)

**Когда можно отказаться:**
- Маленький проект (1-2 источника, 1-2 витрины)
- Источники уже чистые и качественные
- Не нужна историчность
- ELT подход с мощным DWH (трансформации в SQL)

**Когда core обязателен:**
- Много источников и витрин
- Требования к data governance
- Нужна историчность (SCD)
- Regulatory compliance (аудит, GDPR)

---

#### Вопрос 8: Кто такие Кимбалл и Инмон? В чём заключаются их подходы? В чём разница?

**Ответ:**

**Две основные методологии проектирования DWH:**

**Ralph Kimball (Кимбалл) — Bottom-Up, Dimensional Modeling**

**Подход:**
- Начинаем с **Data Marts** (бизнес-процессов)
- Star/Snowflake schema (факты + измерения)
- Денормализация для производительности
- Business-oriented (для аналитиков)

**Архитектура:**
```
Source → ETL → Data Marts (Star Schema) → BI
               ├─ Sales Mart
               ├─ Finance Mart
               └─ Marketing Mart
```

**Особенности:**
- Быстрая разработка (начинаем с одного mart'а)
- Дублирование данных между mart'ами
- Проще для бизнес-пользователей

---

**Bill Inmon (Инмон) — Top-Down, Normalized Model**

**Подход:**
- Единое **Enterprise Data Warehouse** (EDW)
- Нормализация (3NF) — single source of truth
- Data Marts строятся ИЗ EDW
- IT-oriented (для инженеров)

**Архитектура:**
```
Source → ETL → EDW (3NF) → Data Marts → BI
                   │
               (normalized)
```

**Особенности:**
- Долгая разработка (сначала весь EDW)
- Нет дублирования (все из EDW)
- Сложнее для аналитиков (много JOIN'ов)

---

**Сравнение:**

| Аспект | Kimball | Inmon |
|--------|---------|-------|
| **Подход** | Bottom-Up (снизу вверх) | Top-Down (сверху вниз) |
| **Схема** | Star/Snowflake | 3NF (нормализация) |
| **Начало проекта** | С одного Data Mart | С полного EDW |
| **Time to market** | Быстро | Медленно |
| **Гибкость** | Высокая (добавляем mart'ы) | Низкая (изменяем EDW) |
| **Дублирование** | Да | Нет |
| **Для кого** | Бизнес-пользователи | IT инженеры |
| **Query performance** | Быстро (денормализация) | Медленнее (много JOIN) |
| **Сложность** | Проще | Сложнее |

**Гибридный подход (самый популярный):**
```
Source → Raw → Core (3NF, Inmon) → Marts (Star, Kimball) → BI
```
- Core слой по Inmon (нормализация, single source)
- Mart'ы по Kimball (star schema, для отчётов)

---

#### Вопрос 9: Что такое Якорная модель и Data Vault?

**Ответ:**

**Data Vault — методология моделирования DWH**

**Создатель:** Dan Linstedt (2000)

**Назначение:**
- Гибкое хранилище для Enterprise Data Warehouse
- Историчность, аудит, масштабируемость
- Независимость от источников

**Основные сущности:**

1. **Hub (хаб)** — бизнес-ключи
2. **Link (связь)** — связи между хабами
3. **Satellite (сателлит)** — описательные атрибуты

**Когда использовать:**
- Много источников с частыми изменениями
- Нужна полная историчность
- Regulatory compliance
- Agile разработка DWH

---

**Anchor Model (Якорная модель)**

**Похожа на Data Vault, но:**
- **Anchor (якорь)** = Hub
- **Attribute** = Satellite (но каждый атрибут отдельно!)
- **Tie** = Link
- **Knot** = Reference data

**Отличие от DV:**
- Ещё более гранулярная (каждый атрибут — отдельная таблица)
- Более гибкая, но сложнее в запросах

**На практике:**
- Data Vault — популярен (Enterprise DWH)
- Anchor Model — редко (слишком сложен)

---

#### Вопрос 10: Из чего состоит Data Vault?

**Ответ:**

**Три типа таблиц в Data Vault 2.0:**

**1. Hub (хаб) — бизнес-объекты**

Хранит уникальные бизнес-ключи.

```sql
CREATE TABLE hub_customer (
    customer_hk BINARY(16) PRIMARY KEY,  -- hash key (MD5/SHA)
    customer_id VARCHAR(50),              -- business key
    load_date TIMESTAMP,
    record_source VARCHAR(50)
);
```

**Поля:**
- `*_hk` — hash key (surrogate)
- Business key(s)
- Metadata (load_date, record_source)

---

**2. Link (связь) — отношения между хабами**

Хранит связи many-to-many.

```sql
CREATE TABLE link_order (
    order_hk BINARY(16) PRIMARY KEY,       -- link hash key
    customer_hk BINARY(16),                 -- FK to hub_customer
    product_hk BINARY(16),                  -- FK to hub_product
    order_id VARCHAR(50),                   -- business key
    load_date TIMESTAMP,
    record_source VARCHAR(50)
);
```

---

**3. Satellite (сателлит) — описательные атрибуты**

Хранит изменяемые данные (SCD Type 2).

```sql
CREATE TABLE sat_customer (
    customer_hk BINARY(16),                 -- FK to hub
    load_date TIMESTAMP,                    -- начало действия
    load_end_date TIMESTAMP,                -- конец действия (NULL = current)
    -- Descriptive attributes:
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(20),
    PRIMARY KEY (customer_hk, load_date)
);
```

---

**Дополнительные сущности:**

**4. PIT (Point-In-Time) — снимки на момент времени**
- Оптимизация для JOIN'ов сателлитов
- Хранит ссылки на актуальные версии

**5. Bridge — аггрегации связей**
- Упрощение запросов

---

**Пример схемы:**
```
        Satellite               Satellite
        (атрибуты)              (атрибуты)
             ↓                       ↓
         Hub_Customer ←─ Link_Order ─→ Hub_Product
         (ключи)         (связь)         (ключи)
```

**Hash Keys:**
```python
# Генерация hash key
customer_hk = MD5(customer_id)
order_hk = MD5(customer_hk + product_hk + order_id)
```

---

#### Вопрос 11: Что находится в хабе?

**Ответ:**

**Hub (хаб) содержит:**

**1. Hash Key (surrogate key)**
```sql
customer_hk BINARY(16)  -- MD5/SHA1 от business key
```
- Генерируется детерминированно
- Быстрые JOIN'ы

**2. Business Key (бизнес-ключ)**
```sql
customer_id VARCHAR(50)  -- id из source системы
```
- Уникальный идентификатор сущности
- Может быть composite: `(user_id, system_code)`

**3. Metadata (метаданные)**
```sql
load_date TIMESTAMP           -- когда загружена запись
record_source VARCHAR(50)     -- источник ('CRM', 'Web', 'Mobile')
```

**Что НЕ находится в хабе:**
- ❌ Описательные атрибуты (имя, email, адрес) → Satellite
- ❌ Связи с другими объектами → Link
- ❌ Транзакционные данные → Link + Satellite

**Полная структура Hub:**
```sql
CREATE TABLE hub_customer (
    customer_hk BINARY(16) PRIMARY KEY,
    customer_id VARCHAR(50) UNIQUE NOT NULL,
    load_date TIMESTAMP NOT NULL,
    record_source VARCHAR(50) NOT NULL
);
```

**Пример данных:**
| customer_hk | customer_id | load_date | record_source |
|-------------|-------------|-----------|---------------|
| 0x3A5F... | C12345 | 2024-01-15 | CRM |
| 0x8B2D... | W67890 | 2024-01-16 | Web |

**Правило:** Hub содержит только **что** (какой объект), но не **какой** (атрибуты объекта).

---

#### Вопрос 12: Какие подходы для разделения сателлитов для хаба есть?

**Ответ:**

**Стратегии разделения Satellite:**

**1. По частоте изменений (Rate of Change)**
```sql
-- Часто меняющиеся поля
sat_customer_fast (
    customer_hk, load_date,
    status, last_login, balance  -- меняются часто
)

-- Редко меняющиеся поля
sat_customer_slow (
    customer_hk, load_date,
    first_name, last_name, birth_date  -- меняются редко
)
```
**Плюс:** Меньше версий для стабильных атрибутов

---

**2. По источнику данных (Source System)**
```sql
sat_customer_crm (
    customer_hk, load_date,
    crm_id, account_manager, segment  -- из CRM
)

sat_customer_web (
    customer_hk, load_date,
    web_id, registration_date, preferences  -- из Web
)
```
**Плюс:** Независимые загрузки, trace источника

---

**3. По функциональности (Domain/Context)**
```sql
sat_customer_personal (
    customer_hk, load_date,
    first_name, last_name, birth_date
)

sat_customer_contact (
    customer_hk, load_date,
    email, phone, address
)

sat_customer_financial (
    customer_hk, load_date,
    account_number, balance, credit_limit
)
```
**Плюс:** Безопасность (разные access rights), чёткая организация

---

**4. По типу данных (Large Objects)**
```sql
sat_customer_core (
    customer_hk, load_date,
    first_name, email, status  -- обычные поля
)

sat_customer_blob (
    customer_hk, load_date,
    profile_photo BLOB,
    documents JSON  -- большие объекты
)
```
**Плюс:** Производительность (не загружаем BLOB без необходимости)

---

**5. Монолитный (один Satellite)**
```sql
sat_customer (
    customer_hk, load_date,
    first_name, last_name, email, phone, ...  -- все атрибуты
)
```
**Плюс:** Простота
**Минус:** Большие версии, медленные загрузки

---

**Рекомендации:**
- **Начать с монолитного** (KISS principle)
- **Разделять при необходимости:**
  - Разные rate of change
  - Разные источники
  - Security/compliance требования

---

#### Вопрос 13: Какие плюсы и минусы Data Vault? Когда его использование оправдано, а когда нет?

**Ответ:**

**Плюсы Data Vault ✅:**

1. **Гибкость и масштабируемость**
   - Легко добавлять новые источники
   - Новые атрибуты → новый Satellite
   - Новые связи → новый Link

2. **Историчность (Audit Trail)**
   - Полная история изменений (SCD Type 2)
   - Compliance (GDPR, SOX, HIPAA)

3. **Параллельная загрузка**
   - Hub, Link, Satellite независимы
   - Можно грузить параллельно

4. **Trace источников**
   - record_source хранит откуда данные
   - Легко отладить проблемы

5. **Agile-friendly**
   - Можно добавлять источники инкрементально

**Минусы Data Vault ❌:**

1. **Сложность запросов**
   - Много JOIN'ов (Hub → Satellite → Link)
   - Нужен дополнительный слой (Mart)

2. **Большое количество таблиц**
   - 3-5 таблиц на одну сущность
   - Сложнее поддерживать

3. **Избыточность данных**
   - Hash keys, метаданные дублируются
   - Больше места

4. **Крутая кривая обучения**
   - Не интуитивно для новичков
   - Нужна специфичная экспертиза

5. **Overhead на малых проектах**
   - Избыточно для простых случаев

---

**Когда использовать Data Vault:**

✅ **Да:**
- Enterprise DWH (много источников)
- Частые изменения в источниках
- Regulatory compliance (банки, медицина)
- Agile разработка
- Нужна полная историчность
- Много разработчиков (параллельные потоки)

❌ **Нет:**
- Маленький проект (1-3 источника)
- Стабильные источники (редко меняются)
- Простая аналитика (можно обойтись Star Schema)
- Нет требований к историчности
- Ограниченный бюджет/время
- Команда без DV экспертизы

---

**Альтернативы:**
- **Kimball (Star Schema)** — для простых проектов
- **Inmon (3NF)** — для умеренной сложности
- **Data Lakehouse** — для современных облачных DWH

---

#### Вопрос 14: Зачем нужны сурогатные ключи? Когда их нужно добавлять, а когда нет?

**Ответ:**

**Сурогатный ключ (Surrogate Key)** — искусственный уникальный идентификатор, не имеющий бизнес-смысла.

**Примеры:**
```sql
-- Автоинкремент
customer_sk INTEGER IDENTITY PRIMARY KEY

-- Hash
customer_hk BINARY(16)  -- MD5(customer_id)

-- UUID
order_sk UUID DEFAULT gen_random_uuid()
```

---

**Зачем нужны:**

1. **Независимость от источника**
   - Source key может измениться
   - Surrogate key стабилен

2. **Компактность**
   - INT (4 bytes) vs VARCHAR(50) (50+ bytes)
   - Быстрее JOIN'ы, меньше места

3. **Составные natural keys**
   - Natural: `(country, region, city)` — 3 колонки
   - Surrogate: `location_sk` — 1 колонка

4. **Конфиденциальность**
   - Скрывают реальные id (user_id, order_id)

5. **Историчность (SCD Type 2)**
   - Одному natural key соответствует несколько surrogate

```sql
-- SCD Type 2 с surrogate key
customer_sk | customer_id | name    | valid_from | valid_to
1           | C123        | Alice   | 2024-01-01 | 2024-06-01
2           | C123        | Alice B.| 2024-06-01 | NULL
-- Surrogate key отличается для версий
```

---

**Когда добавлять:**

✅ **Да:**
- **Dimension tables (Kimball)**
- **Data Vault** (hash keys обязательно)
- Составные natural keys
- SCD Type 2 (историчность)
- Natural key нестабилен
- Конфиденциальность важна

❌ **Нет:**
- **Fact tables** (можно использовать composite key)
- Простые staging таблицы
- Natural key уникален и стабилен (например, UUID)
- Performance критичен (лишний JOIN на surrogate)
- Малый проект (overhead не оправдан)

---

**Примеры:**

**С surrogate key (Dimension):**
```sql
dim_customer (
    customer_sk INT PRIMARY KEY,  -- surrogate
    customer_id VARCHAR(50),       -- natural key
    name, email, phone, ...
)

fact_orders (
    order_id INT,
    customer_sk INT,  -- FK to surrogate
    product_sk INT,
    amount
)
```

**Без surrogate key (Simple staging):**
```sql
stg_customer (
    customer_id VARCHAR(50) PRIMARY KEY,  -- natural key
    name, email, phone, ...
)
```

---

**Рекомендация:**
- В **Kimball dimensions** — всегда surrogate keys
- В **Data Vault** — hash keys (тип surrogate)
- В **staging/ODS** — можно без surrogate
- В **fact tables** — зависит (обычно FK на surrogate dimensions)

---

### 📊 Slowly Changing Dimensions

#### Вопрос 15: Что такое SCD? Как работает SCD Type 2?

**Ответ:**

**SCD (Slowly Changing Dimension)** — методы отслеживания изменений в dimension таблицах.

**Типы SCD:**

**SCD Type 0** — не отслеживаем изменения
```sql
-- Перезаписываем
UPDATE dim_customer SET name = 'New Name' WHERE id = 1;
```

**SCD Type 1** — перезаписываем (теряем историю)
```sql
id | name   | city
1  | Alice  | NYC  → UPDATE → Moscow
-- История потеряна
```

**SCD Type 2** — храним историю (новая версия)
```sql
sk | id | name  | city   | valid_from | valid_to   | is_current
1  | 1  | Alice | NYC    | 2024-01-01 | 2024-06-01 | false
2  | 1  | Alice | Moscow | 2024-06-01 | NULL       | true
-- История сохранена, две версии записи
```

**SCD Type 3** — храним предыдущее значение
```sql
id | name  | current_city | previous_city
1  | Alice | Moscow       | NYC
-- Только одна предыдущая версия
```

**SCD Type 4** — отдельная история таблица
```sql
dim_customer (id, name, city)  -- текущие
dim_customer_history (id, name, city, valid_from, valid_to)  -- история
```

**SCD Type 6 (1+2+3)** — гибрид

---

**SCD Type 2 — подробно:**

**Структура таблицы:**
```sql
CREATE TABLE dim_customer (
    customer_sk INT IDENTITY PRIMARY KEY,  -- surrogate key
    customer_id VARCHAR(50),                -- natural key
    name VARCHAR(100),
    email VARCHAR(100),
    city VARCHAR(50),
    -- SCD Type 2 поля:
    valid_from DATE,
    valid_to DATE,                          -- NULL = текущая версия
    is_current BOOLEAN DEFAULT TRUE
);
```

**Процесс обновления:**

**1. Приходит новая запись (name изменился):**
```sql
-- Старая запись
customer_sk=1, customer_id='C123', name='Alice', city='NYC', 
valid_from='2024-01-01', valid_to=NULL, is_current=true
```

**2. Закрываем старую версию:**
```sql
UPDATE dim_customer 
SET valid_to = '2024-06-01', is_current = false
WHERE customer_id = 'C123' AND is_current = true;
```

**3. Вставляем новую версию:**
```sql
INSERT INTO dim_customer (customer_id, name, city, valid_from, valid_to, is_current)
VALUES ('C123', 'Alice B.', 'NYC', '2024-06-01', NULL, true);
```

**4. Результат:**
```sql
customer_sk | customer_id | name     | city | valid_from | valid_to   | is_current
1           | C123        | Alice    | NYC  | 2024-01-01 | 2024-06-01 | false
2           | C123        | Alice B. | NYC  | 2024-06-01 | NULL       | true
```

**Использование в запросах:**

```sql
-- Текущая версия
SELECT * FROM dim_customer WHERE is_current = true;

-- История на конкретную дату
SELECT * FROM dim_customer 
WHERE customer_id = 'C123' 
  AND '2024-03-15' BETWEEN valid_from AND COALESCE(valid_to, '9999-12-31');

-- JOIN с фактами
SELECT f.*, d.*
FROM fact_orders f
JOIN dim_customer d ON f.customer_sk = d.customer_sk
-- автоматически correct version через surrogate key
```

---

#### Вопрос 16: Если запись будет удалена, как это можно отобразить в SCD?

**Ответ:**

**Методы отображения удаления:**

**1. Soft Delete с флагом (популярный)**
```sql
ALTER TABLE dim_customer ADD COLUMN is_deleted BOOLEAN DEFAULT FALSE;

-- При удалении
UPDATE dim_customer 
SET valid_to = CURRENT_DATE, 
    is_current = false,
    is_deleted = true  -- флаг удаления
WHERE customer_id = 'C123' AND is_current = true;
```

**2. Специальное значение deleted_date**
```sql
ALTER TABLE dim_customer ADD COLUMN deleted_date DATE;

UPDATE dim_customer 
SET deleted_date = CURRENT_DATE,
    valid_to = CURRENT_DATE,
    is_current = false
WHERE customer_id = 'C123' AND is_current = true;
```

**3. Tomb Record (новая запись с маркером)**
```sql
-- Закрыть текущую
UPDATE dim_customer SET valid_to = CURRENT_DATE, is_current = false
WHERE customer_id = 'C123' AND is_current = true;

-- Вставить "tombstone"
INSERT INTO dim_customer (customer_id, name, city, valid_from, is_current, is_deleted)
VALUES ('C123', NULL, NULL, CURRENT_DATE, true, true);
```

**4. SCD Type 3 с deleted_flag**
```sql
customer_sk | customer_id | name  | city | status
1           | C123        | Alice | NYC  | DELETED
-- Перезаписываем атрибуты, добавляем статус
```

**5. Отдельная таблица deleted records**
```sql
CREATE TABLE dim_customer_deleted (
    customer_sk INT,
    deleted_date DATE,
    deleted_reason VARCHAR(255)
);

-- При удалении
INSERT INTO dim_customer_deleted 
VALUES (customer_sk, CURRENT_DATE, 'Closed account');
```

---

**Сравнение методов:**

| Метод | Плюсы | Минусы |
|-------|-------|--------|
| is_deleted flag | Просто, всё в одной таблице | Дополнительная колонка |
| deleted_date | Понятно когда удалено | Дополнительная колонка |
| Tombstone record | Явная версия удаления | Новая строка |
| Отдельная таблица | Не засоряет основную | Дополнительная таблица |

---

**Пример с is_deleted:**
```sql
-- До удаления
customer_sk | customer_id | name  | valid_from | valid_to | is_current | is_deleted
1           | C123        | Alice | 2024-01-01 | NULL     | true       | false

-- После удаления
1           | C123        | Alice | 2024-01-01 | 2024-06-15 | false    | true
```

**Запросы:**
```sql
-- Только активные
SELECT * FROM dim_customer WHERE is_current = true AND is_deleted = false;

-- Только удалённые
SELECT * FROM dim_customer WHERE is_deleted = true;

-- История включая удалённые
SELECT * FROM dim_customer WHERE customer_id = 'C123';
```

---

### 🖥️ MPP (Massively Parallel Processing)

#### Вопрос 17: Что такое MPP? Чем отличаются от EPP? Как работает один из них?

**Ответ:**

**MPP (Massively Parallel Processing)** — архитектура, где запрос выполняется параллельно на множестве узлов.

**Примеры MPP БД:**
- Greenplum, Vertica, Teradata, Redshift, Snowflake, ClickHouse

---

**EPP (Enterprise Parallel Processing) / SMP (Symmetric Multiprocessing)** — традиционная БД на одном сервере с несколькими CPU.

**Примеры EPP:**
- PostgreSQL, MySQL, Oracle, SQL Server (на одном сервере)

---

**Отличия:**

| Аспект | MPP | EPP/SMP |
|--------|-----|---------|
| **Узлы** | Много серверов (nodes) | Один сервер |
| **CPU** | Сотни-тысячи ядер | 8-64 ядра |
| **Память** | Distributed (каждый node свою) | Shared (общая RAM) |
| **Диски** | Distributed (каждый node свой) | Shared (общий storage) |
| **Масштабирование** | Горизонтальное (добавить nodes) | Вертикальное (больше RAM/CPU) |
| **Данные** | Распределены (partitioned) | Централизованы |
| **Query** | Параллельно на всех nodes | Параллельно на ядрах CPU |
| **Network** | Критичен (inter-node) | Не важен |

---

**Как работает MPP (на примере Greenplum):**

**Архитектура:**
```
       Master Node
            │
    ┌───────┼───────┐
    │       │       │
Segment1 Segment2 Segment3
 (node1)  (node2)  (node3)
```

**Компоненты:**

1. **Master Node** — координатор:
   - Принимает запрос от клиента
   - Создаёт план выполнения
   - Распределяет работу по Segments
   - Собирает результаты

2. **Segment Nodes** — workers:
   - Хранят часть данных (partition)
   - Выполняют запрос на своих данных
   - Возвращают результат Master'у

---

**Выполнение запроса:**

```sql
SELECT country, COUNT(*) FROM users GROUP BY country;
```

**Шаги:**

1. **Master** получает запрос
2. **Master** создаёт план:
   - Scatter: распределить запрос на все Segments
   - Gather: собрать результаты
3. **Каждый Segment** выполняет:
   ```sql
   SELECT country, COUNT(*) FROM users_partition_N GROUP BY country;
   ```
4. **Master** агрегирует результаты:
   ```sql
   -- Segment1: USA=1000, UK=500
   -- Segment2: USA=1500, UK=700
   -- Final: USA=2500, UK=1200
   ```

---

**Распределение данных (Distribution Key):**

```sql
CREATE TABLE users (
    id INT,
    name TEXT,
    country TEXT
) DISTRIBUTED BY (id);  -- partition key
```

**Данные распределяются по hash(id):**
```
Segment1: id IN (1, 4, 7, 10, ...)
Segment2: id IN (2, 5, 8, 11, ...)
Segment3: id IN (3, 6, 9, 12, ...)
```

---

**Преимущества MPP:**
- ✅ Горизонтальное масштабирование
- ✅ Огромные датасеты (петабайты)
- ✅ Высокая параллельность

**Недостатки:**
- ❌ Сложность (cluster management)
- ❌ Network overhead (shuffle)
- ❌ Data skew проблемы

---

#### Вопрос 18: Зачем нужны MPP? Как хранятся таблицы в MPP?

**Ответ:**

**Зачем нужны MPP:**

1. **Большие данные (Big Data)**
   - Обработка петабайтов
   - Один сервер не справится

2. **Производительность**
   - Запрос выполняется параллельно на 100 узлах
   - Ускорение в 100 раз (идеально)

3. **Горизонтальное масштабирование**
   - Добавить nodes → больше мощности
   - Не нужно покупать дорогой сервер

4. **Аналитика (OLAP)**
   - Сканирование больших таблиц
   - Агрегации, JOIN'ы

---

**Как хранятся таблицы:**

**1. Distributed (распределённые) — по умолчанию**

Данные распределены по Segments через hash(distribution_key).

```sql
CREATE TABLE orders (
    order_id INT,
    user_id INT,
    amount DECIMAL
) DISTRIBUTED BY (user_id);
```

**Распределение:**
```
Segment1: user_id % 3 = 0  →  [order1, order4, order7, ...]
Segment2: user_id % 3 = 1  →  [order2, order5, order8, ...]
Segment3: user_id % 3 = 2  →  [order3, order6, order9, ...]
```

**Плюсы:**
- ✅ Параллельная обработка
- ✅ Масштабируется

**Минусы:**
- ❌ Shuffle при JOIN (если ключи разные)

---

**2. Replicated (реплицированные) — малые таблицы**

Полная копия на каждом Segment.

```sql
CREATE TABLE dim_country (
    country_code CHAR(2),
    country_name VARCHAR(100)
) DISTRIBUTED REPLICATED;
```

**Хранение:**
```
Segment1: [вся таблица]
Segment2: [вся таблица]
Segment3: [вся таблица]
```

**Плюсы:**
- ✅ Нет shuffle при JOIN
- ✅ Быстрый локальный JOIN

**Минусы:**
- ❌ Дублирование данных
- ❌ Только для малых таблиц (<1M rows)

---

**3. Random (случайное распределение)**

```sql
CREATE TABLE logs (
    log_id INT,
    message TEXT
) DISTRIBUTED RANDOMLY;
```

**Когда использовать:**
- Таблица не JOIN'ится
- Равномерное распределение важнее скорости JOIN

---

**Колоночное хранение (Columnar Storage):**

MPP БД обычно колоночные (Greenplum AO, Vertica, ClickHouse).

```
Row-oriented (традиционная):
[id=1, name=Alice, age=30] [id=2, name=Bob, age=25]

Column-oriented:
[id: 1, 2, ...] [name: Alice, Bob, ...] [age: 30, 25, ...]
```

**Плюсы для аналитики:**
- ✅ Читаем только нужные колонки
- ✅ Лучшая компрессия
- ✅ SIMD оптимизации

---

#### Вопрос 19: Как в Greenplum укладываются данные?

**Ответ:**

**Greenplum — MPP база на основе PostgreSQL.**

**Процесс укладки данных:**

**1. Выбор Distribution Key**
```sql
CREATE TABLE orders (
    order_id INT,
    user_id INT,
    product_id INT,
    amount DECIMAL
) DISTRIBUTED BY (user_id);  -- ключ распределения
```

**Почему user_id:**
- ✅ Частые JOIN с dim_user
- ✅ Хорошая кардинальность (равномерность)

---

**2. Распределение по Segments**

**Hash-based distribution:**
```python
segment_number = hash(user_id) % number_of_segments

# Пример:
# user_id=123 → hash=456 → 456 % 8 = 0 → Segment 0
# user_id=456 → hash=789 → 789 % 8 = 5 → Segment 5
```

---

**3. Типы хранения таблиц**

**a) Heap (row-oriented) — по умолчанию**
```sql
CREATE TABLE orders (...) WITH (appendonly=false);
```
- Как PostgreSQL
- UPDATE/DELETE эффективны
- Для OLTP-like нагрузки

**b) Append-Only Row (AO Row)**
```sql
CREATE TABLE orders (...) WITH (appendonly=true, orientation=row);
```
- Только INSERT (no in-place UPDATE)
- Лучше компрессия
- Для OLAP (append-only данные)

**c) Append-Only Column (AO Column)**
```sql
CREATE TABLE orders (...) WITH (appendonly=true, orientation=column);
```
- Колоночное хранение
- Отличная компрессия
- Идеально для аналитики

---

**4. Компрессия**

```sql
CREATE TABLE orders (...)
WITH (
    appendonly=true, 
    orientation=column,
    compresstype=zstd,  -- алгоритм
    compresslevel=5     -- уровень
);
```

**Алгоритмы:**
- `zstd` — быстрый, хорошая компрессия (рекомендуется)
- `zlib` — медленнее, лучше компрессия
- `lz4` — очень быстрый

---

**5. Партиционирование**

```sql
CREATE TABLE orders (
    order_id INT,
    order_date DATE,
    amount DECIMAL
) DISTRIBUTED BY (order_id)
PARTITION BY RANGE (order_date) (
    START ('2024-01-01') END ('2024-12-31') EVERY (INTERVAL '1 month')
);
```

**Комбинация:**
- **Distribution** — между Segments (горизонтально)
- **Partitioning** — внутри Segment (вертикально)

```
Segment1:
  ├─ orders_2024_01
  ├─ orders_2024_02
  └─ orders_2024_03

Segment2:
  ├─ orders_2024_01
  ├─ orders_2024_02
  └─ orders_2024_03
```

---

**6. Индексы**

```sql
-- B-Tree индекс
CREATE INDEX idx_order_date ON orders(order_date);

-- Bitmap индекс (для low-cardinality колонок)
CREATE INDEX idx_status ON orders USING BITMAP(status);
```

**Особенность MPP:**
- Индекс создаётся на каждом Segment локально
- Полезны для фильтрации, но не всегда нужны (columnar scan быстрый)

---

**Оптимальная укладка для аналитики:**

```sql
CREATE TABLE fact_orders (
    order_id BIGINT,
    user_id INT,
    order_date DATE,
    amount DECIMAL
)
WITH (
    appendonly=true,
    orientation=column,
    compresstype=zstd,
    compresslevel=5
)
DISTRIBUTED BY (user_id)  -- часто JOIN с dim_user
PARTITION BY RANGE (order_date) (
    START ('2024-01-01') END ('2024-12-31') EVERY (INTERVAL '1 month')
);
```

---

#### Вопрос 20: Что такое перекос данных? Как он может возникнуть?

**Ответ:**

**Data Skew (перекос данных)** — неравномерное распределение данных между узлами кластера.

**Пример перекоса:**
```
Segment1: 10,000,000 строк  ← ❌ Перегружен
Segment2: 1,000 строк       ← ✅ Простаивает
Segment3: 500 строк         ← ✅ Простаивает
```

**Проблема:**
- Segment1 обрабатывает данные медленно
- Другие Segments простаивают
- Запрос длится столько, сколько Segment1
- **Нет параллелизма!**

---

**Причины возникновения:**

**1. Плохой Distribution Key (низкая кардинальность)**
```sql
-- ❌ ПЛОХО: country (низкая кардинальность)
CREATE TABLE users (...) DISTRIBUTED BY (country);

-- Распределение:
Segment1: country='USA'  → 80% данных ← Перекос!
Segment2: country='UK'   → 15% данных
Segment3: other          → 5% данных
```

**2. Популярные значения (Hot Keys)**
```sql
-- user_id вроде хороший ключ, но...
CREATE TABLE orders (...) DISTRIBUTED BY (user_id);

-- Если есть super_user с 1M заказов:
Segment5: user_id=12345 → 1,000,000 заказов ← Перекос!
Other Segments: обычные users → 100 заказов
```

**3. NULL значения**
```sql
-- Все NULL попадают на один Segment
CREATE TABLE data (...) DISTRIBUTED BY (optional_field);

-- Если 50% строк с NULL:
Segment2: optional_field=NULL → 50% данных ← Перекос!
```

**4. Даты (календарные аномалии)**
```sql
CREATE TABLE events (...) DISTRIBUTED BY (event_date);

-- Если 90% событий за последнюю неделю:
Segment3: '2024-02-20' → огромное количество ← Перекос!
```

**5. Sequential ID**
```sql
-- Автоинкрементный id
CREATE TABLE orders (...) DISTRIBUTED BY (order_id);

-- Если загружаем батчами:
Batch1 (order_id 1-10000) → все на один Segment
Batch2 (order_id 10001-20000) → все на другой Segment
```

---

**Обнаружение перекоса:**

**Greenplum:**
```sql
-- Проверка распределения строк
SELECT gp_segment_id, COUNT(*) as row_count
FROM table_name
GROUP BY gp_segment_id
ORDER BY row_count DESC;

-- Идеально: примерно одинаковые значения
-- Перекос: один Segment >> других
```

**Spark:**
```python
# Проверка partition sizes
df.rdd.glom().map(len).collect()
# [100000, 500, 300, 200]  ← Перекос в первой партиции
```

---

**Последствия:**
- ❌ Медленные запросы
- ❌ Out of memory на перегруженном узле
- ❌ Неэффективное использование ресурсов
- ❌ Shuffle bottleneck

---

#### Вопрос 21: Чем Spark отличается от Greenplum?

**Ответ:**

**Apache Spark vs Greenplum:**

| Аспект | Spark | Greenplum |
|--------|-------|-----------|
| **Тип** | Вычислительный движок | MPP база данных |
| **Основное применение** | Batch/Stream обработка | Аналитические запросы (OLAP) |
| **Хранение данных** | Не хранит (читает из HDFS/S3) | Хранит данные |
| **Язык запросов** | Python/Scala/SQL | SQL |
| **Архитектура** | Driver + Executors | Master + Segments |
| **Память** | In-memory (RAM) | Disk-based с кэшем |
| **Схема данных** | Schema-on-read (гибкая) | Schema-on-write (строгая) |
| **Транзакции** | Нет (ETL процессы) | Есть (ACID) |
| **Индексы** | Нет | Есть |
| **Оптимизатор** | Catalyst | PostgreSQL-based |
| **Форматы** | Parquet, ORC, JSON, CSV | Внутренний (heap/AO) |
| **Скорость** | Быстрее (in-memory) | Медленнее (disk I/O) |
| **Масштабирование** | Динамическое (add executors) | Статическое (add segments) |
| **Use case** | ETL, ML, Stream processing | DWH, BI queries |

---

**Когда использовать:**

**Spark:**
- ✅ ETL pipeline (transform данных)
- ✅ Machine Learning (MLlib)
- ✅ Stream processing (Structured Streaming)
- ✅ Большие batch transformations
- ✅ Работа с Data Lake (HDFS, S3)
- ✅ Сложная логика (Python/Scala)

**Greenplum:**
- ✅ Data Warehouse (хранение)
- ✅ BI queries (SELECT, JOIN, GROUP BY)
- ✅ OLAP аналитика
- ✅ Concurrency (много пользователей)
- ✅ ACID транзакции
- ✅ Индексы и оптимизации

---

**Типичный стек:**
```
Data Lake (S3/HDFS)
      ↓
   [Spark ETL]  ← трансформации
      ↓
  [Greenplum]   ← хранилище и BI
      ↓
   Tableau/Power BI
```

---

#### Вопрос 22: Как работает JOIN в Spark?

**Ответ:**

**Типы JOIN в Spark:**

**1. Broadcast Join (самый быстрый)**

Малая таблица реплицируется на все Executors.

```python
# Малая таблица (<10MB)
small_df = spark.read.parquet("dim_country")  # 100 строк
large_df = spark.read.parquet("fact_orders")  # 1B строк

result = large_df.join(broadcast(small_df), "country_code")
```

**Как работает:**
```
Master: Broadcast small_df → все Executors
        (копия малой таблицы на каждом Executor)

Executor1: [small_df копия] JOIN [large_df partition 1]
Executor2: [small_df копия] JOIN [large_df partition 2]
Executor3: [small_df копия] JOIN [large_df partition 3]

→ БЕЗ SHUFFLE!
```

**Плюсы:**
- ✅ Нет shuffle (очень быстро)
- ✅ Линейная масштабируемость

**Минусы:**
- ❌ Малая таблица должна поместиться в память Executor

---

**2. Shuffle Hash Join**

Обе таблицы shuffle по join key, затем hash join.

```python
df1 = spark.read.parquet("table1")  # 100M строк
df2 = spark.read.parquet("table2")  # 50M строк

result = df1.join(df2, "user_id")
```

**Как работает:**
```
Stage 1: Shuffle обе таблицы по user_id
  Partition1: user_id % 200 = 0
  Partition2: user_id % 200 = 1
  ...

Stage 2: Hash Join внутри каждой партиции
  Executor1: hash(table1_part1) JOIN hash(table2_part1)
  Executor2: hash(table1_part2) JOIN hash(table2_part2)
```

**Плюсы:**
- ✅ Работает для больших таблиц

**Минусы:**
- ❌ Shuffle (медленно, network I/O)
- ❌ Требует память для hash table

---

**3. Sort-Merge Join (для очень больших таблиц)**

Обе таблицы shuffle → sort → merge.

```python
# Очень большие таблицы
result = df1.join(df2, "user_id")
```

**Как работает:**
```
Stage 1: Shuffle обе таблицы по join key
Stage 2: Sort каждую партицию
Stage 3: Merge sorted партиции
```

**Плюсы:**
- ✅ Не требует держать таблицу в памяти
- ✅ Работает для огромных датасетов

**Минусы:**
- ❌ Shuffle + Sort (медленно)

---

**4. Cartesian Product (избегать!)**

```python
# БЕЗ join ключа
result = df1.crossJoin(df2)
```

**Результат:** N × M строк (взрыв данных!)

---

**Выбор типа JOIN (автоматический):**

Spark Catalyst optimizer выбирает стратегию:

1. **Малая таблица (<10MB)?** → Broadcast Join
2. **Одна таблица < другой × 3?** → Shuffle Hash Join
3. **Иначе** → Sort-Merge Join

**Принудительно:**
```python
from pyspark.sql.functions import broadcast

# Broadcast JOIN
df1.join(broadcast(df2), "key")

# Shuffle Hash Join
df1.hint("shuffle_hash").join(df2, "key")

# Sort-Merge Join
df1.hint("merge").join(df2, "key")
```

---

#### Вопрос 23: Чем плох shuffle?

**Ответ:**

**Shuffle — перераспределение данных между Executors по сети.**

**Проблемы shuffle:**

**1. Network I/O (медленно)**
```
Executor1 → Network → Executor2 (100GB данных)
           ↓
      Bottleneck
```
- Передача данных по сети медленнее RAM/Disk
- Ограничена пропускная способность сети

---

**2. Disk I/O (промежуточные файлы)**
```
Shuffle Write → Disk → Shuffle Read
```
- Spark пишет промежуточные файлы на диск
- Disk I/O — узкое место

---

**3. Сериализация/Десериализация**
```
Memory → Serialize → Network → Deserialize → Memory
```
- CPU overhead на (де)сериализацию
- Kryo быстрее Java serialization, но всё равно overhead

---

**4. Увеличение latency**
```
Stage 1 (map) → Shuffle → Stage 2 (reduce)
        ↓          ↓           ↓
     10 sec    50 sec      10 sec
     
Total: 70 sec (shuffle = 71% времени!)
```

---

**5. Memory pressure**
- Данные накапливаются в памяти перед отправкой
- Out of Memory риск при больших shuffle

---

**6. Skew (перекос данных)**
```
Key=A: 1,000,000 records → Executor1 ← медленно
Key=B: 100 records → Executor2 ← быстро, простаивает
```
- Неравномерное распределение
- Один Executor тормозит весь запрос

---

**7. Увеличение Spark UI сложности**
- Больше Stages
- Сложнее отладка

---

**Когда происходит shuffle:**
- `groupBy()`, `reduceByKey()`, `join()`, `distinct()`, `repartition()`, `orderBy()`, `union()` (иногда)

**Как минимизировать:**
1. **Broadcast малые таблицы**
2. **Кэшировать данные** перед shuffle
3. **Оптимизировать partition size**
4. **Избегать `groupBy` → использовать `reduceByKey`**
5. **Фильтровать данные ДО shuffle**
6. **Использовать `coalesce` вместо `repartition`** (когда уменьшаем партиции)

---

#### Вопрос 24: Как решить проблему перекоса данных?

**Ответ:**

**Техники борьбы с Data Skew:**

**1. Salting (соль) — добавить случайный ключ**

Разбить hot key на несколько ключей.

```python
from pyspark.sql.functions import concat, lit, rand

# Добавить salt (0-9)
df_salted = df.withColumn("salted_key", concat(col("user_id"), lit("_"), (rand() * 10).cast("int")))

# JOIN с салted ключом
result = df_salted.join(df2_salted, "salted_key")

# Удалить salt
result = result.drop("salted_key")
```

**Как работает:**
```
До:
user_id=12345 → 1,000,000 строк → Partition 1 ← Перекос!

После:
user_id_0 → 100,000 строк → Partition 1
user_id_1 → 100,000 строк → Partition 2
...
user_id_9 → 100,000 строк → Partition 10
```

---

**2. Skewed Join Hint (Spark 3.0+)**

```python
df1.hint("skew", "user_id").join(df2, "user_id")
```

Spark автоматически разбивает skewed keys.

---

**3. Broadcast Join для малой таблицы**

```python
from pyspark.sql.functions import broadcast

# Малая таблица не shuffle
result = large_df.join(broadcast(small_df), "key")
```

---

**4. Фильтрация перед JOIN**

```python
# Убрать NULL значения (часто вызывают skew)
df_filtered = df.filter(col("user_id").isNotNull())

# Фильтрация hot keys отдельно
popular_users = [12345, 67890]  # известные hot keys
df_normal = df.filter(~col("user_id").isin(popular_users))
df_hot = df.filter(col("user_id").isin(popular_users))

# Обрабатываем отдельно
result_normal = df_normal.join(df2, "user_id")
result_hot = df_hot.join(broadcast(df2), "user_id")  # broadcast для hot keys

result = result_normal.union(result_hot)
```

---

**5. Repartition перед операцией**

```python
# Перераспределить данные равномерно
df_repart = df.repartition(200, "user_id")

result = df_repart.join(df2, "user_id")
```

---

**6. Увеличить `spark.sql.shuffle.partitions`**

```python
spark.conf.set("spark.sql.shuffle.partitions", "400")  # default 200
```

Больше партиций → меньше данных на партицию → меньше skew impact.

---

**7. Adaptive Query Execution (AQE) — Spark 3.0+**

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

Spark автоматически обнаруживает и обрабатывает skew.

---

**8. Custom Partitioner**

```python
# RDD API
def custom_partitioner(key):
    if key == 12345:  # hot key
        return hash(key) % 100  # разбить на 100 партиций
    else:
        return hash(key) % 10

rdd_partitioned = rdd.partitionBy(110, custom_partitioner)
```

---

**9. Greenplum: изменить Distribution Key**

```sql
-- Плохой distribution key
CREATE TABLE orders (...) DISTRIBUTED BY (country);

-- Хороший distribution key (высокая кардинальность)
CREATE TABLE orders (...) DISTRIBUTED BY (order_id);
```

---

**Диагностика перекоса:**

**Spark UI:**
- Stage → Tasks
- Ищем задачи с непропорционально долгим временем
- "Input Size / Records" — если одна задача >> других

**Код:**
```python
# Посмотреть распределение
df.groupBy("user_id").count().orderBy(desc("count")).show()
# Если топ-1 user_id >> остальных → skew

# Размер партиций
df.rdd.glom().map(len).collect()
# [100000, 500, 300, 200] ← Первая партиция skewed
```

---

## 💻 Практика

Задачи:

_На момент составления файла практических задач не было предоставлено._

---

[← На главную](../README.md)