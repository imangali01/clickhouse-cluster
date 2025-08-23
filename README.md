# README: Архитектура ClickHouse RAW + BI

## ClickHouse Cluster Architecture

### 1. `cluster_raw`

* **Назначение:** основное хранилище данных (ingestion, обработка, витрины уровня DWH).
* **Структура:** 2 шарда × 2 реплики.

  * `shard1`: `clickhouse-01-01`, `clickhouse-01-02`
  * `shard2`: `clickhouse-02-01`, `clickhouse-02-02`
* **Особенности:** включена внутренняя репликация (`internal_replication=true`).

📌 На схеме: левый блок с четырьмя репликами (`shard1-replica1/2`, `shard2-replica1/2`).

---

### 2. `cluster_bi`

* **Назначение:** выделенный кластер для BI-нагрузки (дашборды, отчёты).
* **Структура:** 2 шарда × 1 реплика.

  * `shard_bi1`: `clickhouse-bi-01` (является `shard1_replica3`)
  * `shard_bi2`: `clickhouse-bi-02` (является `shard2_replica3`)
* **Особенности:** разгружает продуктивные реплики `cluster_raw`, используется только для чтения.

📌 На схеме: правый блок с двумя BI-репликами.

---

### 3. `cluster_full`

* **Назначение:** объединяющий кластер для работы со всеми нодами сразу.
* **Структура:**

  * `shard1`: `clickhouse-01-01`, `clickhouse-01-02`, `clickhouse-bi-01`
  * `shard2`: `clickhouse-02-01`, `clickhouse-02-02`, `clickhouse-bi-02`
* **Особенности:** используется для глобальных распределённых запросов и администрирования.

📌 На схеме: внешний прямоугольник, объединяющий `cluster_raw` и `cluster_bi`.

---

## Архитектура таблиц

Система разделена на два логических слоя: RAW и BI.

### 📝 Резюме

* `cluster_raw` — продуктивное хранилище данных (ингест, обработка, витрины уровня DWH).
* `cluster_bi` — выделенные BI-реплики для отчётности и дашбордов.
* `cluster_full` — «суперкластер» для объединённого доступа и сервисных задач.

![ClickHouse BI Architecture](./static/architecture.jpg)

1. [Все соединения в DBeaver](./static/dbeaver.jpg)
2. [Таблицы кластера `cluster_raw`](./static/shard_raw.jpg)
3. [Таблицы кластера `cluster_bi`](./static/shard_bi.jpg)

---

## RAW слой (`cluster_raw`)

> ⚡ Таблицы этого слоя нужно создавать через соединения ClickHouse, относящиеся к кластеру **`cluster_raw`**.

```sql
CREATE TABLE IF NOT EXISTS default.person_local ON CLUSTER 'cluster_raw'
(
    id UInt64,
    name String,
    age UInt8,
    last_dt DateTime
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/person_local',
    '{replica}'
)
PARTITION BY toYYYYMM(last_dt)
ORDER BY (id);

CREATE TABLE IF NOT EXISTS default.person ON CLUSTER 'cluster_raw'
AS default.person_local
ENGINE = Distributed('cluster_raw', default, person_local, id);
```

> ⚡ Витрины создаются через соединения ClickHouse, относящиеся к кластеру **`cluster_full`**.

```sql
CREATE TABLE IF NOT EXISTS default.dm_person_local ON CLUSTER 'cluster_full'
(
    id UInt64,
    name String,
    age_group String,
    last_dt DateTime
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/dm_person_local',
    '{replica}'
)
PARTITION BY toYYYYMM(last_dt)
ORDER BY (id);

CREATE TABLE IF NOT EXISTS default.dm_person ON CLUSTER 'cluster_full'
AS default.dm_person_local
ENGINE = Distributed('cluster_full', default, dm_person_local, id);
```

#### Пример данных

```sql
INSERT INTO default.person VALUES
(1, 'Alice', 25, now()),
(2, 'Bob', 17, now()),
(3, 'Charlie', 42, now()),
(4, 'Diana', 33, now());

INSERT INTO default.dm_person
SELECT
    id,
    name,
    multiIf(age < 18, 'child', age < 40, 'young', 'adult'),
    last_dt
FROM default.person;
```

---

## BI слой (`cluster_bi`)

> ⚡ Таблицы этого слоя нужно создавать через соединения ClickHouse, относящиеся к кластеру **`cluster_bi`**.

```sql
CREATE TABLE IF NOT EXISTS default.bi_dm_person_local ON CLUSTER 'cluster_bi'
(
    id UInt64,
    name String,
    age_group String,
    last_dt DateTime
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/bi_dm_person_local',
    '{replica}'
)
PARTITION BY toYYYYMM(last_dt)
ORDER BY (id);

CREATE TABLE IF NOT EXISTS default.bi_dm_person ON CLUSTER 'cluster_bi'
AS default.bi_dm_person_local
ENGINE = Distributed('cluster_bi', default, bi_dm_person_local, id);
```

#### Репликация витрины

```sql
INSERT INTO default.bi_dm_person
SELECT *
FROM default.dm_person;
```

---

## Проверка

```sql
-- Проверка исходных данных (кластер cluster_raw)
SELECT * FROM person;

-- Проверка витрины RAW (кластер cluster_raw, cluster_full или cluster_bi)
SELECT * FROM dm_person;

-- Проверка витрины BI (кластер cluster_bi)
SELECT * FROM bi_dm_person;
```



## ClickHouse + S3

Нужно создать bucket `clickhouse` в [minio](http://localhost:19001/)
```sql
-- выгрузка в parquet
INSERT INTO FUNCTION s3('http://minio:19002/clickhouse/person_2.parquet', 'Parquet')
SELECT * FROM default.person;
```


```sql
-- чтение из parquet
SELECT count(id), countDistinct(id)
FROM s3('http://minio:19002/clickhouse/person_*.parquet', 'Parquet');
```

```sql
-- чтение из parquet через кластер clickhouse
SELECT count(id), countDistinct(id)
FROM s3Cluster('cluster_raw', 'http://minio:19002/clickhouse/person_*.parquet', 'Parquet');
```


```sql
CREATE TABLE s3_person_local
(
    id UInt64,
    name String,
    age UInt8,
    last_dt DateTime
)
ENGINE = S3('http://minio:19002/clickhouse/person.parquet', 'Parquet');

select * from s3_person_local
```