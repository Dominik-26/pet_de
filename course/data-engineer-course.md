[← На главную](../README.md)

# Программа курса: Основы Data Engineering

## Оглавление

1. [Секция 1: Python](#секция-1-python)
2. [Секция 2: SQL](#секция-2-sql)
3. [Секция 3: Введение в реляционные базы данных](#section-3)
4. [Секция 4: Основы Data Warehouse](#section-4)
5. [Секция 5: Airflow & Kafka](#section-5)
6. [Секция 6: HDFS](#section-6)
7. [Секция 7: Apache Spark](#section-7)
8. [Секция 8: ClickHouse](#section-8)
9. [Секция 9: S3 и объектное хранилище](#section-9)
10. [Топ главы : Trino, Iceberg и др](#section-10)

---

## Секция 1: Python

### Программа обучения

#### Модуль 1: Базовые алгоритмы и структуры данных

**Источник:** [Алгоритмы и структуры данных (МФТИ)](https://cs.mipt.ru/algo/category/sem_1.html)

Изучить разделы с **6-го по 10-й**:

| № | Раздел | Описание |
|---|--------|---------|
| 6 | Списки | Контест на списками |
| 7 | Контрольная работа №1 | Контрольная работа по пройденным темам |
| 8 | Сортировки | Алгоритмы сортировок |
| 9 | Рекурсия | Рекурсивные алгоритмы |
| 10 | Быстрые сортировки | Алгоритмы быстрых сортировок |

**Подхода к обучению:**
- Почитай материалы и разобраться с теорией
- При возникновении вопросов используй GPT с промптами
- Просите примеры задач и практические примеры

#### Модуль 2: Видеоресурсы по сортировкам и алгоритмам

**Видео: Сортировки** [https://www.youtube.com/watch?v=6sMGvQEFFt8](https://www.youtube.com/watch?v=6sMGvQEFFt8)
- Понимание принципов алгоритмов сортировки
- Визуализация работы различных алгоритмов

**Видео: Динамическое программирование** [https://youtu.be/UVAfng6OCW0?si=z6BMo2UlQbDFL2sx](https://youtu.be/UVAfng6OCW0?si=z6BMo2UlQbDFL2sx)
- Основные концепции динамического программирования
- Примеры задач и их решение

#### Модуль 3: Продвинутое программирование на Python

**Источник:** [Продвинутое программирование на Python (МФТИ)](https://cs.mipt.ru/advanced_python)

Изучить модули с **5-го по 9-й**:
- Темы, выходящие за рамки базового синтаксиса
- При возникновении вопросов используй GPT с запросом на примеры
- Просите готовые примеры кода и объяснения

#### Модуль 4: Общий справочник по Python

**Источник:** [Habr: Полное руководство по Python](https://habr.com/ru/articles/728568/)
- Полный справочник по синтаксису и возможностям Python
- Используй как справочник при необходимости

#### Модуль 5: Контекстные менеджеры

**Источник:** [Habr: Контекстные менеджеры в Python](https://habr.com/ru/articles/739326/)
- Глубокое погружение в механизм контекстных менеджеров
- Практические примеры использования

### Практические задачи

#### LeetCode Algorithms

**Источник:** [LeetCode - Algorithms Problems](https://leetcode.com/problemset/algorithms/)

**Уровень сложности:** Easy → Medium

Начни с задач уровня **Easy**, затем переходи к более сложным в зависимости от прогресса.

### Контрольные вопросы по Python

Убедись, что ты понимаешь следующие концепции:

1. **Изменяемые и неизменяемые типы данных в Python** — назови все типы и объясни различия
2. **Разница между `is` и `==`** — когда использовать каждый оператор
3. **Принципы ООП** — инкапсуляция, наследование, полиморфизм, абстракция
4. **Производительность поиска** — где быстрее поиск элементов: в списке или в словаре и почему
5. **Ключи словаря** — какие типы данных могут быть ключами и почему
6. **Порядок ключей в словаре** — может ли он изменяться в современных версиях Python
7. **Кортеж как ключ** — может ли кортеж быть ключом словаря
8. **Хешируемость объектов** — что нужно для использования в качестве ключа словаря
9. **Контекстные менеджеры** — что это такое и зачем нужны
10. **Реализация контекстного менеджера** — как его создать
11. **Методы для контекстного менеджера** — какие методы необходимо реализовать (`__enter__`, `__exit__`)
12. **Class Methods и Static Methods** — отличия и применение
13. **Итераторы и генераторы** — принцип работы, отличия, примеры использования
14. **Декоратор** — Что такое декоратор

---

## Секция 2: SQL

### Полный справочник по SQL

**Источник:** [SQL Полная памятка — Google Документы](https://docs.google.com/document/d/1TDzfSVYTNEQbLJv-yrNPZSQqR-oCqBcdO7nSgPNHMPI/edit?tab=t.0)

### Основные темы: Джоины

#### Материалы для изучения

1. **Связи между таблицами:** [Stepik - Шаг 1](https://stepik.org/lesson/308885/step/1?unit=291011)
2. **Запросы на выборку и соединение таблиц:** [Stepik - Шаг 1](https://stepik.org/lesson/308886/step/1?unit=291012)
3. **Задачи практики:** [Stepik - Шаг 8: База данных "Учебная аналитика по курсу"](https://stepik.org/lesson/404275/step/8?unit=393473)
   - Выполни все задания в этом шаге

### Практические задачи на LeetCode

**Источник:** [LeetCode - Database Problems](https://leetcode.com/problemset/database/)

**Уровень сложности:** Medium

#### Задачи на оконные функции (Easy)

- [Rank Scores](https://leetcode.com/problems/rank-scores/description/)
- [Second Highest Salary](https://leetcode.com/problems/second-highest-salary/description/)

#### Задачи на подзапросы и CTE

- [Department Highest Salary](https://leetcode.com/problems/department-highest-salary/description/)
- [Product Sales Analysis III](https://leetcode.com/problems/product-sales-analysis-iii/description/)

**Рекомендация:** Если задачи даются легко, переходи к сложным. Если нет — продолжай решать задачи среднего уровня.

#### Сложные задачи (попробуй разными подходами)

- [Department Top Three Salaries](https://leetcode.com/problems/department-top-three-salaries/description/)
- [Trips and Users](https://leetcode.com/problems/trips-and-users/description/)

**Попробуй решить с использованием:**
- Оконных функций
- Джоинов
- Подзапросов

#### Задачи Hard по SQL

**Источник:** [StrataScratch - SQL Problems](https://www.stratascratch.com/)

---

<a name="section-3"></a>
## Секция 3: Введение в реляционные базы данных

### Теоретические материалы

1. **ОЛTP vs OLAP системы:** [Zen: Введение в реляционные БД](https://dzen.ru/a/ZumWFZ9ztwDXdcQc)
2. **Виды баз данных:** [Habr: Большой обзор типов СУБД](https://habr.com/ru/companies/amvera/articles/754702/)
3. **Основы реляционных БД:** [Google Диск: Основные материалы](https://drive.google.com/drive/folders/11OLy9jEoAD7KJs2RvnFyokTZLyWZeyqR)

### Индексы

**Источник:** [ROADMAPPERS - Индексы и партиции](https://halltape.github.io/HalltapeRoadmapDE/Indexes_and_partitions/)

### GreenPlum

**Источник:** [ROADMAPPERS - GreenPlum](https://halltape.github.io/HalltapeRoadmapDE/GREENPLUM/)

Хорошо написано описание распределённой обработки данных и параллельных вычислений.

### Контрольные вопросы

1. **Оконные функции vs Агрегирующие функции** — в чем различие и когда использовать каждую
2. **Типы джоинов** — INNER, LEFT, RIGHT, FULL, CROSS
3. **Физические типы джоинов** — hash join, nested loop, merge join
4. **`COUNT(*)` vs `COUNT(строки)`** — в чем различие
5. **Первичный ключ** — что это такое, какие еще ключи существуют (уникальный, внешний)
6. **Производительность вставки** — быстрее ли вставка в таблицу с первичными ключами или без
7. **Индексы** — почему не стоит всегда навешивать индексы
8. **Индексы** - что такое кластеризованный и некластеризованный индекс?
9. **Индексы** - как работает b-tree index?
10. **GreenPlum** — как он работает и какие его особенности
11. **MPP системы** — зачем нужны и в чем их преимущества
12. **Выбор джоина** — что работает быстрее: hash-join или nested-loop при большой и маленькой таблице
13. **Оптимизация запросов** — как менять типы джоинов с помощью хинтов, `UNION ALL` vs `UNION`
14. **Команды удаления:** `DROP`, `TRUNCATE`, `DELETE` — в чем разница

---

<a name="section-4"></a>
## Секция 4: Основы Data Warehouse

### Теоретические материалы

**Источник:** [Google Диск: Папка с материалами](https://drive.google.com/drive/folders/1RqQl1EAKkDZni0urrzOxRnyWKzxC3-wx)

При возникновении вопросов просили видеоматериалы.

### Контрольные вопросы

1. **Слои хранения данных** — какие слои существуют и их назначение
2. **DataLake vs DWH** — приведи примеры и объясни различия
3. **OLAP vs OLTP системы** — какие базы данных подходят для каждой
4. **SCD2** — что это такое и как реализуется
5. **Модель звёздочка** — структура и назначение
6. **Таблица фактов и представлений** — что это такое
7. **Кимбалл vs Инмон** — в чем разница моделей и где каждая применяется

---

<a name="section-5"></a>
## Секция 5: Airflow & Kafka

### Apache Airflow

**Источник:** [ROADMAPPERS - Airflow](https://halltape.github.io/HalltapeRoadmapDE/AIRFLOW/)

#### Контрольные вопросы

1. **Dataset в Airflow** — что это такое
2. **Sensor** — что это и когда использовать
3. **Передача данных** — как передавать данные между задачами
4. **Operator vs Task vs Hook vs Sensor** — в чем отличия
5. **Типы операторов** — какие ты использовал и примеры

### Apache Kafka

**Источник:** [ROADMAPPERS - Kafka](https://halltape.github.io/HalltapeRoadmapDE/KAFKA/)


#### Контрольные вопросы

1. **Producer и Consumer** — что это такое и как они работают
2. **Partition в Kafka** — как происходит разделение и распределение
3. **Log Retention** — что это такое и какой по умолчанию
4. **Типы доставки сообщений** — at-most-once, at-least-once, exactly-once

---
<a name="section-6"></a>
## Секция 6: HDFS

### Материалы для изучения

1. **HDFS Overview:** [ROADMAPPERS - HADOOP](https://halltape.github.io/HalltapeRoadmapDE/HADOOP/)
2. **Hadoop Ecosystem:** [ROADMAPPERS - HADOOP Ecosystem](https://halltape.github.io/HalltapeRoadmapDE/HADOOP/ECOSYSTEM_HADOOP/)

#### Контрольные вопросы

1. **Producer и Consumer** — что это такое и как они работают
2. **Partition в Kafka** — как происходит разделение и распределение
3. **Log Retention** — что это такое и какой по умолчанию
4. **Типы доставки сообщений** — at-most-once, at-least-once, exactly-once

Изучи архитектуру Hadoop, распределённую файловую систему и компоненты экосистемы.

---
<a name="section-7"></a>
## Секция 7: Apache Spark

### Архитектура и основы

**Архитектура спарк:** [ROADMAPPERS - Spark Architecture](https://halltape.github.io/HalltapeRoadmapDE/SPARK/ARCHITECTURE/)

**Про методы и функции спарка:** [ROADMAPPERS - Spark Advanced](https://halltape.github.io/HalltapeRoadmapDE/SPARK/ADVANCED/)

Изучи все разделы, включая продвинутые темы.

### Основные концепции

| Концепция | Описание |
|-----------|---------|
| **DataFrame API** | Отличия от RDD |
| **Spark Streaming** | Где можно использовать |
| **Driver** | Что это и какую роль выполняет |
| **Executor** | Что это и как они работают |
| **SparkContext** | Что это и зачем нужен |
| **Процесс вычисления** | Как происходит выполнение операций |
| **Ленивые операции** | Когда они выполняются |
| **Actions vs Transformations** | Различия и примеры каждого |
| **Shuffle операции** | Как данные перемешиваются |
| **Broadcast** | Как и зачем использовать |
| **Cache vs Persist** | Различия и применение |
| **Adaptive Query Execution** | Что делает `spark.sql.adaptive.enabled: true` |
| **Repartition vs Coalesce** | Когда использовать каждый |
| **Skew данных** | Что это и как с этим бороться |
| **UDF** | Что это и как используется |

### Практические вопросы - знать что это за параметры
  "spark.yarn.queue": "search",
  
  "spark.driver.cores": 5,
  
  "spark.driver.memory": "20g",
  
  "spark.executor.cores": 5,
  
  "spark.executor.memory": "20g",
  
  "spark.executor.instances": 100,
  
  "spark.default.parallelism": 10000,
  
  "spark.sql.adaptive.enabled": true,
  
  "spark.sql.shuffle.partitions": 10000,

### Пример задачи (определи трансформации и действия)

```
1) df.filter(F.col("date")=="2024").sum("actions").aggby(day)
2) df.sum("actions").aggby(day).filter(F.col("date")=="2024").sum("actions").aggby(day)
```

Какие операции здесь трансформации, а какие действия? Какое выражение работает быстрее и почему?

---

<a name="section-8"></a>
## Секция 8: ClickHouse

### Справочник по ClickHouse

**Источник:** [Google Документы: ClickHouse](https://docs.google.com/document/d/1Deqs-oPDtHMkXy9_yvxtCuNxb_IiD4Fa0yLxy-tfcUo/edit?tab=t.0)


### Контрольные вопросы

1. **Хранение данных** — как ClickHouse хранит и организует данные
2. **Движки** — что это и какие они бывают
3. **MergeTree** — как это работает
4. **Индексы в ClickHouse** — какие типы используются
5. **Семейство MergeTree** — какие движки входят в семейство
6. **Primary Key vs Order By** — в чем различие при создании таблицы
7. **Кардинальность** — что это и как она влияет на ключ распределения
8. **Партиции** — как они устроены и взаимодействуют с primary key
9. **Распределённые таблицы** — как сделать таблицу в кластере
10. **Мутации** — что это такое и когда использовать
11. **UPDATE в ClickHouse** — как работает эта операция
12. **Materialized view** — что это в кликхауз
13. Разница WHERE и PREWHERE

---

<a name="section-9"></a>
## Секция 9: S3 и объектное хранилище

### Справочник по S3

**Источник:** [Google Документы: S3 и объектное хранилище](https://docs.google.com/document/d/1aXVGCDV4lLnxP3jii1ryt8wtHo_3y1sSwmvQvnzm1dw/edit?tab=t.0)

Изучи основы объектного хранилища, концепции S3 и интеграцию с другими сервисами.

---

<a name="section-10"></a>
## Секция 10: Топ главы — Trino, Iceberg и др.

---

### 🔹 Trino

- [Статья про Трино ](https://habr.com/ru/companies/cedrusdata/articles/744934/?ysclid=mjcwpglpgu510925958)
- [Что такое Трино ](https://bigdataschool.ru/blog/news/what-is-trino/)
- [Эксплуатация Trino](https://habr.com/ru/articles/863854/?ysclid=mjcws0r924930781341)
 
---

### 🔹 Iceberg

- [Статья про Lakehouse](https://halltape.github.io/HalltapeRoadmapDE/DWH/DataLakeHouse/)
- [Cтатья про формат Iceberg ](https://halltape.github.io/HalltapeRoadmapDE/DWH/DataLakeHouse/ICEBERG/)
- Книга про Iceberg  лежит [тут](https://drive.google.com/drive/folders/1V37-u4tQgWICDWUTevm5iV_27aJTnj69) 

### 🔹 Kubernetes

- [Kubernetes](https://docs.google.com/document/d/1S2PhHk67HJB2mH6KA6kHlQdxKcTaEXQu8zphSyYbhg0/edit?tab=t.0#heading=h.mw9dxcr9ln2y)

---

### 🔹 dbt

- [Что такое DBT](https://halltape.github.io/HalltapeRoadmapDE/DBT/)

- [Материализации в DBT](https://docs.getdbt.tech/docs/build/materializations/?ysclid=mlexw562dm970913900)
---

### 🔹 OpenMetadata

- [Openmetadata ]([https://halltape.github.io/HalltapeRoadmapDE/DBT/](https://habr.com/ru/companies/mkb/articles/766716/?ysclid=mlkrh2j141793936410))

---


## Финальный проект

### Придумываем историю

По завершении всех секций, разработай собственный проект Data Engineering, который интегрирует знания из всех изученных разделов.

---

## Рекомендуемый порядок прохождения

### Фаза 1: Фундамент
- ✅ Секция 1: Python (базовые алгоритмы и структуры)
- ✅ Секция 2: SQL (основы и практика)

### Фаза 2: Базы данных и теория
- ✅ Секция 3: Реляционные БД
- ✅ Секция 4: Data Warehouse основы

### Фаза 3: Распределённые системы
- ✅ Секция 5: HDFS
- ✅ Секция 6: Apache Spark

### Фаза 4: Оркестрация и потоковые данные
- ✅ Секция 7: Airflow & Kafka

### Фаза 5: Хранилища данных
- ✅ Секция 8: ClickHouse
- ✅ Секция 9: S3 и объектные хранилища

### Фаза 6: Применение знаний
- ✅ Финальный проект

---

[← На главную](../README.md)
