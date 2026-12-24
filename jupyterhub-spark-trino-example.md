# Учебный пример: JupyterHub — PySpark и Trino на одном стенде

Пример показывает, как в одном ноутбуке JupyterHub:
1. прочитать сырые данные NYC TLC из S3 (`s3a://bronze/mobility/nyc_tlc/yellow/...`) через **PySpark**;
2. посчитать почасовую агрегацию и записать результат в **Iceberg-таблицу через Polaris** (каталог `gold`);
3. прочитать эту же таблицу через **Trino** из Python (`trino` + `sqlalchemy`) с OAuth/JWT-токеном JupyterHub;
4. построить график в ноутбуке.

Никаких паролей в ноутбуке нет: JupyterHub уже кладёт в `builtins` две функции:

- `me()` — имя текущего пользователя (`JUPYTERHUB_USER`);
- `access_token()` — свежий OIDC access token текущего пользователя из Keycloak (берётся из `auth_state` JupyterHub).

---

## 1. Что уже настроено на стенде

### JupyterHub

| Что | Значение |
|---|---|
| URL | https://jupyterhub-demo.okdp.83.166.237.128.nip.io |
| Вход | Keycloak SSO (нужна учётная запись с группой из `platform_admin`, `data_engineer`, `data_scientist`, `business_analyst`, `data_steward`) |
| Профили | **Scientific Python** (scipy-notebook), **Data Science** (datascience-notebook), **PySpark** (all-spark-notebook, по умолчанию) |
| Образ PySpark | `quay.io/okdp/jupyter/all-spark-notebook:spark-3.5.6-python-3.11-java-17-scala-2.12` |
| Образ executor'ов | `quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17` (в профиле PySpark можно выбрать 3.4.4 / 3.5.6 через `profile_options.image`) |
| Spark | Spark driver работает **в вашем поде JupyterHub**, executor'ы создаются в namespace `demo` под ServiceAccount `spark` |

Важно: **Spark работает только в профиле PySpark**. В профилях Scientific Python / Data Science доступны
pandas, scikit-learn, matplotlib/altair, но PySpark и каталожные настройки Spark не подключены.
Если вы уже начали сессию в другом профиле, остановите сервер и перезапустите его с профилем PySpark.

В профиле PySpark JupyterHub заранее передаёт в Spark (`PYSPARK_SUBMIT_ARGS`):

- master `k8s://https://kubernetes.default.svc.cluster.local`, `deployMode=client`, адрес драйвера;
- namespace `demo`, ServiceAccount `spark`, образ executor'ов;
- S3A-настройки для чтения `s3a://bronze`, `s3a://silver`, `s3a://gold` (внутренний S3-совместимый endpoint);
- Iceberg REST-каталоги `silver` и `gold`, указывающие на Polaris.

От вас в ноутбуке нужно добавить к каталогам токен текущего пользователя: `.token(access_token())`.
Это и делает пример ниже.

### Trino

| Что | Значение |
|---|---|
| UI / SQL-редактор | https://trino-demo.okdp.83.166.237.128.nip.io/ (вход через Keycloak) |
| Хост для Python из JupyterHub | `trino-demo.okdp.83.166.237.128.nip.io` |
| Внутренний URL в кластере | `http://demo-trino-main-trino.demo.svc.cluster.local:8080` |
| Каталоги | `bronze` (Hive), `silver`, `gold`, `iceberg` (Iceberg REST/Polaris) |
| Авторизация | OAuth2 для UI и JWT bearer-токен для Python/скриптов |

Пример данных:

- в Trino доступна таблица `bronze.nyc_tlc.yellow` (11 198 026 поездок за 2025-01..2025-03);
- в S3 исходные parquet-файлы лежат по путям:
  `s3a://bronze/mobility/nyc_tlc/yellow/month=2025-01/`, `month=2025-02/`, `month=2025-03/`;
- в `iceberg.dds.weather_observations` уже лежат данные погодного пайплайна (см. третий пример
  [`jupyterhub-ml-dm-mart-example.md`](./jupyterhub-ml-dm-mart-example.md)).

---

## 2. Ноутбук: пошагово

Создайте новый ноутбук в JupyterLab (профиль сервера — **PySpark**) и выполняйте ячейки по порядку.

### Ячейка 1. Проверка пользователя и подключения к Trino

```python
from trino.auth import JWTAuthentication
from sqlalchemy import create_engine
import pandas as pd
import altair as alt

print("Пользователь JupyterHub:", me())

TRINO_HOST = "trino-demo.okdp.83.166.237.128.nip.io"

engine = create_engine(
    f"trino://{me()}@{TRINO_HOST}/bronze/nyc_tlc",
    connect_args={
        "http_scheme": "https",
        "verify": False,
        "auth": JWTAuthentication(access_token()),
    },
)

# Проверка: сколько поездок в bronze
pd.read_sql("SELECT count(*) AS trips FROM bronze.nyc_tlc.yellow", engine)
```

`verify: False` нужен из-за самоподписанного TLS-сертификата ingress-домена. Вместо `me()`
можно передать любое имя, но оставляйте `me()` — так видно, от чьего имени выполняется запрос.

Полезно сразу увидеть каталоги и схемы:

```python
pd.read_sql("SHOW SCHEMAS FROM iceberg", engine)
pd.read_sql("SHOW TABLES FROM iceberg.dds", engine)
```

### Ячейка 2. Spark-сессия с токеном пользователя

```python
import re
from pyspark.sql import SparkSession, functions as F

USER = re.sub(r"[^a-z0-9_]", "_", me().lower())
GOLD_SCHEMA = f"{USER}_nyc"
FULL_TABLE = f"gold.{GOLD_SCHEMA}.yellow_hourly_2025_03_01"

spark = (
    SparkSession.builder
    .appName(f"jupyter-{USER}-nyc-hourly")
    # каталоги silver/gold уже описаны в PYSPARK_SUBMIT_ARGS;
    # добавляем токен текущего пользователя для Polaris
    .config("spark.sql.catalog.silver.token", access_token())
    .config("spark.sql.catalog.gold.token", access_token())
    .config("spark.sql.catalog.silver.token-refresh-enabled", "false")
    .config("spark.sql.catalog.gold.token-refresh-enabled", "false")
    .config("spark.executor.memory", "2g")
    .config("spark.executor.memoryOverhead", "640m")
    .config("spark.executor.cores", 1)
    .config("spark.kubernetes.executor.request.cores", 1)
    .config("spark.kubernetes.executor.limit.cores", 1)
    .getOrCreate()
)

print("Spark version:", spark.version)
spark.sql("SHOW CATALOGS").show(truncate=False)
```

Почему так:

- `spark.sql.catalog.silver.*` / `.gold.*` (REST URI Polaris, `warehouse`, OAuth2 client settings,
  S3 region, vended-credentials) уже приходят из JupyterHub — их не нужно дублировать;
- `.token(access_token())` — это JWT пользователя, с которым Spark ходит в Polaris в REST-каталог;
- `token-refresh-enabled=false` — токен берётся один раз на сессию (как в штатных примерах
  `okdp-examples`). Если сессия живёт долго и токен истёк, создайте новую SparkSession / перезапустите ядро;
- `USER` нужен, чтобы ваши схемы и таблицы не пересекались с чужими в общем проекте `demo`.

### Ячейка 3. Чтение сырья из bronze через PySpark

```python
BRONZE_PATH = "s3a://bronze/mobility/nyc_tlc/yellow/month=2025-03/"

raw = spark.read.parquet(BRONZE_PATH)
raw.printSchema()
raw.limit(5).show(truncate=False)
```

Чтобы пример выполнялся быстро, возьмём только один день (1 марта 2025, UTC; временные метки в данных
наивные, считаем их UTC):

```python
day = raw.filter(
    (F.col("tpep_pickup_datetime") >= F.lit("2025-03-01 00:00:00").cast("timestamp"))
    & (F.col("tpep_pickup_datetime") < F.lit("2025-03-02 00:00:00").cast("timestamp"))
)

print("Поездок за 2025-03-01:", day.count())
```

### Ячейка 4. Агрегация и запись в Iceberg (каталог `gold`)

```python
hourly = (
    day.withColumn("pickup_hour", F.date_trunc("hour", F.col("tpep_pickup_datetime")))
    .groupBy("pickup_hour")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare_amount"), 2).alias("fare_amount_sum"),
        F.round(F.avg("trip_distance"), 2).alias("trip_distance_avg"),
        F.round(F.avg("passenger_count"), 2).alias("passenger_count_avg"),
    )
    .orderBy("pickup_hour")
)

hourly.show(24, truncate=False)

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS gold.{GOLD_SCHEMA}")
hourly.createOrReplaceTempView("hourly_stage")

spark.sql(f"""
CREATE OR REPLACE TABLE {FULL_TABLE}
USING iceberg
AS
SELECT *
FROM hourly_stage
""")

spark.sql(f"SELECT count(*) FROM {FULL_TABLE}").show()
spark.sql(f"SELECT * FROM {FULL_TABLE} ORDER BY pickup_hour").show(24, truncate=False)
```

Что произошло:

- `CREATE NAMESPACE IF NOT EXISTS gold.<user>_nyc` создал namespace в Polaris-каталоге `gold`;
- таблица `gold.<user>_nyc.yellow_hourly_2025_03_01` хранится как Apache Iceberg в `s3://gold/...`;
- `CREATE OR REPLACE TABLE` делает повторный запуск ячейки идемпотентным.

Не запускайте `spark.stop()` до конца работы с Spark в этом ноутбуке: после остановки понадобится
перезапустить ядро, чтобы заново поднять сессию с конфигами.

### Ячейка 5. Читаем ту же таблицу через Trino и строим график

```python
gold_engine = create_engine(
    f"trino://{me()}@{TRINO_HOST}/gold/{GOLD_SCHEMA}",
    connect_args={
        "http_scheme": "https",
        "verify": False,
        "auth": JWTAuthentication(access_token()),
    },
)

df = pd.read_sql(
    f"SELECT * FROM gold.{GOLD_SCHEMA}.yellow_hourly_2025_03_01 ORDER BY pickup_hour",
    gold_engine,
)
df.head()
```

Трино видит ту же Iceberg-таблицу в каталоге `gold` — потому что оба движка смотрят в один Polaris
и один S3-бакет `gold`.

Визуализация (Altair уже установлен в образе, как в примерах `okdp-examples`):

```python
trips_chart = (
    alt.Chart(df)
    .mark_line(point=True, color="#4C78A8")
    .encode(
        x=alt.X("pickup_hour:T", title="Час (UTC)"),
        y=alt.Y("trip_count:Q", title="Количество поездок"),
        tooltip=[
            alt.Tooltip("pickup_hour:T", title="Час"),
            alt.Tooltip("trip_count:Q", title="Поездок"),
            alt.Tooltip("fare_amount_sum:Q", title="Сумма fare", format=".2f"),
        ],
    )
    .properties(title="NYC Yellow Taxi — поездки по часам, 2025-03-01 (UTC)", width=700, height=320)
)

fare_chart = (
    alt.Chart(df)
    .mark_line(point=True, color="#F58518")
    .encode(
        x=alt.X("pickup_hour:T", title="Час (UTC)"),
        y=alt.Y("fare_amount_sum:Q", title="Сумма fare"),
        tooltip=[
            alt.Tooltip("pickup_hour:T", title="Час"),
            alt.Tooltip("fare_amount_sum:Q", title="Сумма fare", format=".2f"),
        ],
    )
    .properties(title="Сумма fare по часам", width=700, height=240)
)

trips_chart & fare_chart
```

Если Altair не отобразил график (например, из-за CDN), используйте matplotlib:

```python
import matplotlib.pyplot as plt

df.plot(x="pickup_hour", y="trip_count", kind="line", marker="o", figsize=(10, 4))
plt.title("NYC Yellow Taxi — поездки по часам, 2025-03-01")
plt.xlabel("Час (UTC)")
plt.ylabel("Количество поездок")
plt.grid(True)
plt.show()
```

### Ячейка 6 (опционально). SQL Magic, как в `okdp-examples`

```python
%load_ext sql
%sql gold_engine
```

```sql
%%sql
SELECT pickup_hour, trip_count, fare_amount_sum
FROM gold.<ваш_логин>_nyc.yellow_hourly_2025_03_01
ORDER BY pickup_hour
LIMIT 5
```

### Ячейка 7 (опционально). Проверка доступа к DDS-витрине через Trino

Тот же `engine` (каталог `bronze`) или `gold_engine` может выполнять запросы с полным именем таблицы:

```python
pd.read_sql(
    """
    SELECT city, count(*) AS observations, round(avg(temperature_c), 2) AS avg_temp_c
    FROM iceberg.dds.weather_observations
    GROUP BY city
    ORDER BY city
    """,
    engine,
)
```

---

## 3. Проверка результата

- В ноутбуке: Spark-сессия запустилась, `SHOW CATALOGS` показывает `silver` и `gold`,
  таблица записалась и читается обратно через PySpark.
- Через Trino: `SELECT count(*) FROM gold.<ваш_логин>_nyc.yellow_hourly_2025_03_01` возвращает 24 строки
  (по одной на каждый час дня), а `SELECT ...` отдаёт те же значения, что и Spark.
- В Polaris Console (https://polaris-console-demo.okdp.83.166.237.128.nip.io/) в каталоге `gold`
  виден namespace `<ваш_логин>_nyc` и ваша таблица.
- В Trino UI (https://trino-demo.okdp.83.166.237.128.nip.io/) таблица доступна в дереве `gold`.

---

## 4. Частые ошибки и нюансы

| Симптом | Причина / решение |
|---|---|
| `ModuleNotFoundError: pyspark` | Сервер запущен в профиле Scientific Python / Data Science. Остановите сервер и запустите с профилем **PySpark** |
| `spark.sql.catalog.gold` не найден / `SHOW CATALOGS` без `silver`/`gold` | Запущены не в PySpark-профиле либо ядро не перезапущено после смены профиля |
| При чтении bronze `403`/`AccessDenied` | Проверьте, что запущен PySpark-профиль (S3A-креды и endpoint приходят из `PYSPARK_SUBMIT_ARGS`); ключи в ноутбуке не хардкодьте |
| При записи в Polaris `Forbidden`/`NotAuthorized` | Проверьте, что в SparkSession передан `.token(access_token())` для каталога `gold` (и `silver`) |
| Долгий первый запуск Spark | Первый executor поднимается 30–90 секунд, это нормально. Прогресс виден в выводе ячеек и в Spark UI/логах драйвера |
| Ошибка после `Token has expired` | Токен JWT живёт ограниченное время; перезапустите ядро и выполните ячейки заново |
| `Table already exists` при `CREATE TABLE` | В примере используется `CREATE OR REPLACE TABLE`; если создаёте вручную — добавляйте `IF NOT EXISTS` или уникальное имя |
| Не удаётся удалить таблицу через Trino (`DROP TABLE ... PURGE`) | В Trino-каталоге Iceberg `DROP TABLE` ходит в Polaris под сервисным принципалом, которому может быть запрещён `DROP_TABLE_WITH_PURGE`. Для пересоздания используйте `CREATE OR REPLACE TABLE`; для удаления — Polaris Console или администратора |
| `verify: False` кажется небезопасным | Это учебный стенд с самоподписанным сертификатом. В проде используйте нормальный CA и `verify: True` |
| Данные в таблице изменились не полностью | В примере фильтр по одному дню `2025-03-01`; измените границы фильтра и имя таблицы, если нужен другой период |

---

## 5. Связь с другими примерами

- [`spark-dag-example.md`](./spark-dag-example.md) — как запускать Spark из Airflow (SparkApplication).
- [`jupyterhub-ml-dm-mart-example.md`](./jupyterhub-ml-dm-mart-example.md) — ML-ноутбук: читает готовую
  DDS-витрину через Trino, обучает модель и пишет прогнозы в ДМ-таблицу Iceberg.
- [`weather-pipeline-example.md`](./weather-pipeline-example.md) — полный пайплайн `raw → dds → ods → dm`,
  который наполняет `iceberg.dds.weather_observations` и `iceberg.dm.weather_city_hourly`.
- [`trino-iceberg.md`](./trino-iceberg.md) — подключение к Trino из UI/Superset/DBeaver и работа со схемами.
