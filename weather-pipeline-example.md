# Учебный пример: пайплайн `raw → dds → ods → dm` каждые 15 минут (Airflow + Spark + Iceberg/Polaris)

Это самодостаточное описание того, как собран и проверен пример пайплайна в OKDP Sandbox:
- источник данных — публичный API **Open-Meteo** (без ключа, данные обновляются каждые 15 минут);
- оркестратор — **Airflow** (`weather_15min_pipeline`, cron `*/15 * * * *`);
- обработка — **PySpark** (Spark Operator, один скрипт на все слои);
- хранение — таблицы **Apache Iceberg** в REST-каталоге **Polaris** (warehouse `demo`);
- сырьё и staging — S3-совместимое хранилище **SeaweedFS** (бакет `bronze`).

Пример уже закоммичен в репозиторий `m1705161/demo_final`:
- коммит `b1f4296` (ветка `main`);
- `airflow/dags/weather_15min_pipeline.py` — DAG;
- `airflow/dags/spark_jobs/weather_etl_job.py` — Spark-скрипт;
- `airflow/dags/.airflowignore` — исключение `spark_jobs/` из парсинга DAG.

---

## 1. Что получилось

### Поток данных

```
Open-Meteo API (3 города: Москва, Санкт-Петербург, Новосибирск)
        │  requests (PythonOperator extract_raw)
        ▼
s3://bronze/raw/open_meteo/dt=YYYY-MM-DD/run=<UTC>/<city>.json   (сырые JSON)
        │  Spark: raw layer (text, wholetext=true)
        ▼
iceberg.raw.weather_api_events        (append-only, исходный JSON + ingest_ts)
        │  Spark: dds layer (from_json, типы, очистка, дедупликация, MERGE)
        ▼
iceberg.dds.weather_observations      (история наблюдений по city+observed_at)
        │  Spark: ods layer (последнее наблюдение по городу + производные поля, MERGE)
        ▼
iceberg.ods.weather_city_current      (актуальное состояние: 1 строка на город)
        │  Spark: dm layer (почасовая агрегация за последние 24 часа, MERGE)
        ▼
iceberg.dm.weather_city_hourly        (витрина для Trino/Superset)
```

Слои лежат в одном Iceberg-каталоге **`iceberg`** (Polaris warehouse `demo`) в отдельных namespace/схемах:
`raw`, `dds`, `ods`, `dm`. В Trino это доступно как `iceberg.raw.weather_api_events`,
`iceberg.dds.weather_observations`, `iceberg.ods.weather_city_current`,
`iceberg.dm.weather_city_hourly`.

### Что было создано, а что уже существовало

**Новые коннекторы вручную НЕ создавались** — переиспользованы коннекторы, уже настроенные в
демо-стенде. Ниже — где именно каждый из них живёт, чтобы можно было повторить на другом стенде.

| Связка | Как устроена | Где настраивается / где хранится |
|---|---|---|
| Airflow → GitHub (DAG) | git-sync init/sidecar в поде `demo-airflow-main-dag-processor` | Release `demo/demo-airflow`, параметр `dagsGitSync` (`repo`, `branch`, `ref`, `subPath`, `period`) |
| Airflow task → S3 | env `AWS_ENDPOINT_URL_S3=http://storage-s3.default.svc.cluster.local:8333`, `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` | pod template Airflow (`demo-airflow-main-config` → `pod_template_file.yaml`), secret `creds-examples-s3` (ключи `accessKey`, `secretKey`) |
| Airflow task → Kubernetes/SparkOperator | kubernetes python client (`load_incluster_config`) создаёт ConfigMap и `SparkApplication` | SA пода `demo-airflow-main-worker`; права даёт Role `spark-role`, привязанная к группе `system:serviceaccounts:demo` |
| Spark → Iceberg/Polaris | REST-каталог Polaris + OAuth2 client_credentials (`PRINCIPAL_ROLE:ALL`) | Spark conf в DAG; креды читаются из secret `creds-demo-polaris-root` (`client_id`, `client_secret`) |
| Spark → S3 (Iceberg) | `S3FileIO` со статическими ключами и path-style | Spark conf в DAG; ключи из secret `creds-examples-s3` (`accessKey`, `secretKey`) |
| Spark → S3 (raw read) | Hadoop S3A `s3a://bronze/...` | Spark conf в DAG + `envSecretKeyRefs` пода Spark (`creds-examples-s3`, поля `S3_ACCESS_KEY`/`S3_SECRET_KEY`) |
| Trino → Iceberg/Polaris | уже готовые каталоги `iceberg`, `silver`, `gold` | ConfigMap `demo-trino-main-trino-catalog` (монтируется в Trino) |

Если поднимать стенд с нуля, эти настройки задаются в values/чартах OKDP (release'ы Airflow, Trino,
JupyterHub/Spark RBAC) — в нашем случае всё это уже было в `project-demo/50-services.yaml`.
Для повторения примера на этом же стенде **достаточно**:
1) положить 3 файла в репозиторий;
2) дождаться git-sync;
3) снять DAG с паузы.
При необходимости — перезапустить под dag-processor (см. шаг 8).

---

## 2. Предварительные условия и доступы

1. **kubectl к кластеру стенда** (есть у преподавателя/админа):
   ```bash
   export PATH="$HOME/vk-cloud-solutions/bin:$PATH"
   export KUBECONFIG="$HOME/Downloads/okdp-akrivyakov_kubeconfig.yaml"
   export OS_PASSWORD="$(cat "$HOME/.vkcloud_pass")"
   ```
2. **GitHub-доступ к `m1705161/demo_final`**:
   - либо вы collaborator с правом Write (push в `main`);
   - либо работаете через Fork → Pull Request (см. `README.md`).
   В нашем запуске использовался SSH-ключ:
   ```bash
   export GIT_SSH_COMMAND="ssh -i ~/Documents/final/key/id_ed25519 -o IdentitiesOnly=yes"
   git clone git@github.com:m1705161/demo_final.git
   ```
3. **Airflow UI** (вход через Keycloak): https://airflow-demo.okdp.83.166.237.128.nip.io
4. **Trino UI** (посмотреть таблицы): https://trino-demo.okdp.83.166.237.128.nip.io
5. **Polaris Console** (посмотреть каталоги/таблицы): https://polaris-console-demo.okdp.83.166.237.128.nip.io

Проверить, что стенд готов (все компоненты живы):
```bash
kubectl -n demo get deploy | grep -E "airflow|polaris|trino|spark"
kubectl -n demo get crd sparkapplications.sparkoperator.k8s.io
kubectl -n demo get secret creds-examples-s3 creds-demo-polaris-root
```

---

## 3. Структура файлов в репозитории

```
demo_final/
└── airflow/
    └── dags/
        ├── .airflowignore               # строкой "spark_jobs/" — исключает скрипты из парсинга DAG
        ├── hello_demo.py                # учебный пример (не относится к пайплайну)
        ├── weather_15min_pipeline.py    # DAG
        └── spark_jobs/
            └── weather_etl_job.py       # PySpark-скрипт на 4 слоя
```

`.airflowignore`:
```
spark_jobs/
```

> Важно: не коммитьте `__pycache__/` и `.pyc`. В репозитории есть `.gitignore`:
> ```
> __pycache__/
> *.pyc
> ```

---

## 4. Пошаговое повторение (на этом же стенде)

### Шаг 1. Подготовить рабочую копию репозитория

```bash
git clone git@github.com:m1705161/demo_final.git
cd demo_final
git pull --rebase origin main
mkdir -p airflow/dags/spark_jobs
```

### Шаг 2. Создать DAG и Spark-скрипт

Файлы можно восстановить из коммита `b1f4296` (если репозиторий уже содержит пример):

```bash
git show b1f4296:airflow/dags/weather_15min_pipeline.py > airflow/dags/weather_15min_pipeline.py
git show b1f4296:airflow/dags/spark_jobs/weather_etl_job.py > airflow/dags/spark_jobs/weather_etl_job.py
git show b1f4296:airflow/dags/.airflowignore > airflow/dags/.airflowignore
```

Если пишете с нуля — ниже описано, что должно быть внутри (полные исходники — в репозитории по
указанным путям, коммит `b1f4296`).

#### 2.1. DAG `airflow/dags/weather_15min_pipeline.py`

Ключевые элементы:

- Константы:
  - `OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"`;
  - `CURRENT_FIELDS = "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,rain,snowfall,weather_code,cloud_cover,surface_pressure,wind_speed_10m,wind_direction_10m"`;
  - города (slug, широта, долгота):
    ```python
    CITIES = [
        {"slug": "moscow",           "latitude": 55.7558, "longitude": 37.6173},
        {"slug": "saint-petersburg", "latitude": 59.9343, "longitude": 30.3351},
        {"slug": "novosibirsk",      "latitude": 55.0084, "longitude": 82.9346},
    ]
    ```
  - `RAW_BUCKET = "bronze"`, `RAW_PREFIX = "raw/open_meteo"`;
  - `SPARK_IMAGE = "quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17"`;
  - `SPARK_SERVICE_ACCOUNT = "spark"`;
  - `CONFIGMAP_NAME = "weather-pipeline-code"`, скрипт монтируется в `/opt/spark/app/weather_etl_job.py`;
  - Polaris:
    ```python
    POLARIS_REST_URI  = "http://demo-polaris-main.demo.svc.cluster.local:8181/api/catalog"
    POLARIS_OAUTH_URI = POLARIS_REST_URI + "/v1/oauth/tokens"
    POLARIS_WAREHOUSE = "demo"
    POLARIS_SECRET_NAME = "creds-demo-polaris-root"
    S3_SECRET_NAME      = "creds-examples-s3"
    ```
- `extract_raw` (PythonOperator):
  - `datetime.now(timezone.utc)` → `run_key = YYYYMMDDTHHMMSSZ`, `run_ts = "YYYY-MM-DD HH:MM:SS"` (UTC);
  - для каждого города `requests.get(..., params={"latitude":..., "longitude":..., "current": CURRENT_FIELDS, "timezone": "UTC"}, timeout=25)`, 3 попытки с backoff;
  - проверка контракта: `payload["current"]["time"]` должен присутствовать, иначе ошибка до записи в raw;
  - `boto3.client("s3", endpoint_url=os.getenv("AWS_ENDPOINT_URL_S3", "http://storage-s3.default.svc.cluster.local:8333"), region_name="us-east-1")`;
  - `put_object(Bucket="bronze", Key=f"raw/open_meteo/dt=YYYY-MM-DD/run={run_key}/{slug}.json", Body=response.content)`;
  - возвращает XCom: `{"run_key": ..., "run_ts": ..., "input_paths": "s3a://bronze/...,s3a://..."}`.
- `submit_weather_layer(layer, **context)` (вызывается 4 раза с `layer = raw|dds|ods|dm`):
  - берёт XCom из `extract_raw`;
  - `config.load_incluster_config()`, `CoreV1Api()`, `CustomObjectsApi()`;
  - публикует текст питоновского скрипта в ConfigMap `weather-pipeline-code` (create → при 409 patch);
  - читает секреты:
    ```python
    polaris = _read_secret(core_api, "creds-demo-polaris-root")   # client_id, client_secret
    s3_creds = _read_secret(core_api, "creds-examples-s3")        # accessKey, secretKey
    ```
    (чтение — `getattr(core_api, "read_namespaced_" + "secret")(name=..., namespace=NAMESPACE)` + base64-декод);
  - `app_name = weather-<layer>-<run_key>` (slug, ≤63 символов), удаляет старую с таким же именем при ретрае;
  - аргументы Spark: `--layer <layer> --run-ts "<run_ts>"`, для raw дополнительно `--input-paths "<...>"`;
  - `sparkConf` (главное):
    ```python
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.catalog.iceberg": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.iceberg.type": "rest",
    "spark.sql.catalog.iceberg.uri": "http://demo-polaris-main.demo.svc.cluster.local:8181/api/catalog",
    "spark.sql.catalog.iceberg.warehouse": "demo",
    "spark.sql.catalog.iceberg.credential": "<client_id>:<client_secret из creds-demo-polaris-root>",
    "spark.sql.catalog.iceberg.scope": "PRINCIPAL_ROLE:ALL",
    "spark.sql.catalog.iceberg.oauth2-server-uri": "http://demo-polaris-main.demo.svc.cluster.local:8181/api/catalog/v1/oauth/tokens",
    "spark.sql.catalog.iceberg.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.iceberg.s3.endpoint": "http://storage-s3.default.svc.cluster.local:8333",
    "spark.sql.catalog.iceberg.s3.path-style-access": "true",
    "spark.sql.catalog.iceberg.s3.region": "us-east-1",
    "spark.sql.catalog.iceberg.s3.access-key-id": "<accessKey из creds-examples-s3>",
    "spark.sql.catalog.iceberg.s3.secret-access-key": "<secretKey из creds-examples-s3>",
    "spark.hadoop.fs.s3a.endpoint": "http://storage-s3.default.svc.cluster.local:8333",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.fast.upload": "true",
    "spark.hadoop.fs.s3a.fast.upload.buffer": "bytebuffer",
    ```
  - `SparkApplication`: `type: Python`, `mode: cluster`, `image: SPARK_IMAGE`, `mainApplicationFile: local:///opt/spark/app/weather_etl_job.py`, `sparkVersion: "3.5.6"`, `restartPolicy: Never`, `timeToLiveSeconds: 3600`, `volumes: [{name: etl-script, configMap: {name: weather-pipeline-code}}]`, driver/executor: `cores: 1`, `memory: "1g"`, `serviceAccount: spark`, `volumeMounts: etl-script → /opt/spark/app`, `envSecretKeyRefs` с `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` из `creds-examples-s3` (`S3_ACCESS_KEY`/`S3_SECRET_KEY`), `env S3_ENDPOINT=http://storage-s3.default.svc.cluster.local:8333`;
  - ожидание статуса каждые 10 сек, таймаут 900 сек; при `FAILED/SUBMISSION_FAILED/UNKNOWN` в ошибку подкладывается хвост лога драйвера (`<app>-driver`, контейнер `spark-kubernetes-driver`, 100 строк).
- DAG:
  ```python
  dag_id="weather_15min_pipeline",
  schedule="*/15 * * * *",
  catchup=False,
  max_active_runs=1,
  retries=1, retry_delay=timedelta(minutes=1),
  ```
  зависимости: `extract_raw >> raw_to_iceberg >> build_dds >> build_ods >> build_dm`.

#### 2.2. Spark-скрипт `airflow/dags/spark_jobs/weather_etl_job.py`

Принимает `--layer raw|dds|ods|dm`, `--run-ts`, `--input-paths`.
В `main()`: `SparkSession.builder.appName(...)`, фиксирует `spark.sql.session.timeZone = "UTC"`, затем
вызывает нужную функцию слоя.

**raw** (`iceberg.raw.weather_api_events`):
- `CREATE NAMESPACE IF NOT EXISTS iceberg.raw`;
- таблица:
  ```sql
  CREATE TABLE IF NOT EXISTS iceberg.raw.weather_api_events (
    ingest_ts   TIMESTAMP NOT NULL,
    source      STRING    NOT NULL,
    city        STRING    NOT NULL,
    raw_payload STRING    NOT NULL
  ) USING iceberg PARTITIONED BY (days(ingest_ts))
  ```
- читает файлы `spark.read.option("wholetext","true").text(paths (s3a://...))`, город из имени файла
  `regexp_extract(input_file_name(), r"/([^/]+)\.json$", 1)`;
- идемпотентность: `DELETE FROM iceberg.raw.weather_api_events WHERE ingest_ts = TIMESTAMP '<run_ts>'` затем `writeTo(...).append()`;
- лог: `[raw] appended N raw events`.

**dds** (`iceberg.dds.weather_observations`):
- читает raw только за `ingest_ts = <run_ts>`;
- парсит `raw_payload` через `from_json` со схемой `PAYLOAD_SCHEMA` (latitude, longitude, timezone, current{time, interval, temperature_2m, relative_humidity_2m, apparent_temperature, precipitation, rain, snowfall, weather_code, cloud_cover, surface_pressure, wind_speed_10m, wind_direction_10m});
- `observed_at = to_timestamp(current.time)` (UTC);
- очистка (drop невалидных строк + лог `parsed/rejected`):
  - non-null `observed_at`, `temperature_c`, `precipitation_mm`;
  - `temperature_c` ∈ [-80, 60];
  - `relative_humidity_pct` ∈ [0, 100];
  - `cloud_cover_pct` ∈ [0, 100];
  - `surface_pressure_hpa` ∈ [800, 1100];
  - `wind_speed_kmh` ∈ [0, 250];
  - `wind_direction_deg` ∈ [0, 360];
  - `precipitation_mm >= 0`;
- дедупликация внутри батча: `row_number() over (partition by city, observed_at order by ingest_ts desc) = 1`;
- схема таблицы: `city, latitude, longitude, timezone, observed_at, temperature_c, apparent_temperature_c, relative_humidity_pct, precipitation_mm, rain_mm, snowfall_cm, weather_code, cloud_cover_pct, surface_pressure_hpa, wind_speed_kmh, wind_direction_deg, ingestion_ts, source`, partitioned by `days(observed_at)`;
- `MERGE INTO ... ON t.city = s.city AND t.observed_at = s.observed_at WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *` (в источнике колонка `ingest_ts` переименовывается в `ingestion_ts`).

**ods** (`iceberg.ods.weather_city_current`):
- берёт из dds последнюю строку на город (`row_number() over (partition by city order by observed_at desc, ingestion_ts desc) = 1`);
- производные поля:
  - `weather_group` по WMO-коду: 0 `clear`, 1–3 `partly_cloudy`, 45/48 `fog`, 51–57 `drizzle`, 61–67 `rain`, 71–77 `snow`, 80–82 `showers`, 85–86 `snow_showers`, 95–99 `thunderstorm`, иначе `other/unknown`;
  - `feels_like_band` по `apparent_temperature_c`: `<0 frost`, `<10 cold`, `<18 cool`, `<25 comfortable`, `<30 warm`, иначе `hot`;
  - `wind_band` по `wind_speed_kmh`: `<1 calm`, `<6 light_air`, `<12 light_breeze`, `<20 gentle_breeze`, `<29 moderate_breeze`, `<39 fresh_breeze`, `<50 strong_breeze`, иначе `gale`;
  - `is_precipitation = precipitation_mm > 0`;
  - `updated_at = ingestion_ts`;
- `MERGE ... ON t.city = s.city`.

**dm** (`iceberg.dm.weather_city_hourly`):
- читает dds за `observed_at >= run_ts - INTERVAL 24 HOURS`;
- группировка по `city` и `date_trunc('hour', observed_at)`;
- метрики: `avg/min/max temperature_c`, `avg apparent_temperature_c`, `avg relative_humidity_pct`, `avg/max wind_speed_kmh`, `sum precipitation_mm`, `count(*)`, `max ingestion_ts as updated_at`;
- `MERGE ... ON t.city = s.city AND t.stat_hour = s.stat_hour`.

### Шаг 3. Проверка синтаксиса перед push

```bash
python3 -m py_compile airflow/dags/weather_15min_pipeline.py \
  airflow/dags/spark_jobs/weather_etl_job.py
rm -rf airflow/dags/__pycache__ airflow/dags/spark_jobs/__pycache__
```

### Шаг 4. Коммит и push в `main`

```bash
git add airflow/dags/.airflowignore airflow/dags/weather_15min_pipeline.py \
  airflow/dags/spark_jobs/weather_etl_job.py .gitignore
git commit -m "Add 15-min weather pipeline DAG (raw -> dds -> ods -> dm in Iceberg)"
git push origin main
```

### Шаг 5. Дождаться git-sync (≈60 сек)

Git-sync в поде `demo-airflow-main-dag-processor` синкает `main` с периодом 60 сек.
Проверить, что новые файлы появились в поде:

```bash
POD=$(kubectl -n demo get pod -l component=dag-processor -o jsonpath='{.items[0].metadata.name}')
kubectl -n demo exec $POD -c dag-processor -- ls -la /opt/airflow/dags/repo/airflow/dags/
```

### Шаг 6. Проверить загрузку DAG

```bash
kubectl -n demo exec $POD -c dag-processor -- airflow dags list-import-errors
kubectl -n demo exec $POD -c dag-processor -- airflow dags list | grep weather
```

Ожидаем строку:
```
weather_15min_pipeline | /opt/airflow/dags/repo/airflow/dags/weather_15min_pipeline.py | ... | dags-folder
```

### Шаг 7. Снять DAG с паузы (ручное действие!)

Новый DAG в Airflow создаётся **на паузе** (`paused=True`), поэтому планировщик его не запускает,
и ручной trigger останется в статусе `queued`. Обязательно:

```bash
kubectl -n demo exec $POD -c dag-processor -- airflow dags unpause weather_15min_pipeline
```

### Шаг 8. Если DAG не появился / планировщик не видит новый DAG

Dag-processor иногда не пересканирует файл до истечения интервала обновления бандла
(`dag_dir_list_interval`), а планировщик держит кэш DAG'ов. Надёжный способ (ручное действие):

```bash
kubectl -n demo delete pod $POD
# дождаться нового пода dag-processor (init git-sync + парсинг DAG)
kubectl -n demo get pod -l component=dag-processor
```

Если DAG уже есть в списке, но trigger создаёт `DagNotFound` — перезапустить и планировщик:

```bash
kubectl -n demo rollout restart deploy/demo-airflow-main-scheduler
```

### Шаг 9. Ручной запуск и наблюдение

```bash
# триггер (CLI из пода dag-processor)
kubectl -n demo exec $POD -c dag-processor -- airflow dags trigger weather_15min_pipeline

# статус запусков
kubectl -n demo exec $POD -c dag-processor -- airflow dags list-runs weather_15min_pipeline

# поды задач и SparkApplication
kubectl -n demo get pods -l dag_id=weather_15min_pipeline
kubectl -n demo get sparkapplications

# логи драйвера конкретного слоя
kubectl -n demo logs weather-dds-<run_key>-driver -c spark-kubernetes-driver --tail=60
kubectl -n demo logs weather-ods-<run_key>-driver -c spark-kubernetes-driver --tail=60
kubectl -n demo logs weather-dm-<run_key>-driver -c spark-kubernetes-driver --tail=60
```

Успешный прогон выглядит так (пример из проверки):

```
weather-raw-20261224t145557z  COMPLETED  -> [raw] appended 3 raw events to iceberg.raw.weather_api_events
weather-dds-20261224t145557z  COMPLETED  -> [dds] parsed=3 rejected=0 merged=3
weather-ods-20261224t145557z  COMPLETED  -> [ods] upserted 3 city rows into iceberg.ods.weather_city_current
weather-dm-20261224t145557z   COMPLETED  -> [dm] upserted 3 hourly rows into iceberg.dm.weather_city_hourly
```

Первый прогон занимает ~4–5 минут (4 SparkApplication), последующие — ~3 минуты; это укладывается
в интервал 15 минут (`max_active_runs=1` не даёт запускам накладываться).

### Шаг 10. Проверка таблиц

**Через Polaris REST API** (без UI; токен берётся из secret, в команде не печатается):

```bash
CID=$(kubectl -n demo get secret creds-demo-polaris-root -o jsonpath='{.data.client_id}' | base64 -d)
CSEC=$(kubectl -n demo get secret creds-demo-polaris-root -o jsonpath='{.data.client_secret}' | base64 -d)
TOK=$(curl -sk -X POST "https://polaris-demo.okdp.83.166.237.128.nip.io/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  --data-urlencode "grant_type=client_credentials" \
  --data-urlencode "client_id=$CID" \
  --data-urlencode "client_secret=$CSEC" \
  --data-urlencode "scope=PRINCIPAL_ROLE:ALL" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

for ns in raw dds ods dm; do
  echo "== $ns"
  curl -sk -H "Authorization: Bearer $TOK" \
    "https://polaris-demo.okdp.83.166.237.128.nip.io/api/catalog/v1/demo/namespaces/$ns/tables"
  echo
done
```

Ожидаемые таблицы:
- `raw.weather_api_events`
- `dds.weather_observations`
- `ods.weather_city_current`
- `dm.weather_city_hourly`

**Через Trino** (UI https://trino-demo.okdp.83.166.237.128.nip.io):

```sql
SHOW SCHEMAS FROM iceberg;
SHOW TABLES FROM iceberg.dm;
SELECT * FROM iceberg.dm.weather_city_hourly ORDER BY stat_hour DESC, city LIMIT 20;
SELECT city, observed_at, temperature_c, weather_group, feels_like_band
FROM iceberg.ods.weather_city_current ORDER BY city;
SELECT count(*) AS raw_events FROM iceberg.raw.weather_api_events;
```

(В Trino доступ к таблицам идёт через тот же Polaris-каталог `iceberg`, поэтому отдельно
регистрировать таблицы не нужно — Spark создал их в namespace'ах Polaris, и Trino видит их сразу.)

---

## 5. Ручные действия — сводка

На этом стенде при первой настройке/эксплуатации примера выполнялись только эти ручные шаги:

| Шаг | Зачем | Команда / место |
|---|---|---|
| Добавить collaborator в GitHub (или Fork+PR) | право push в `m1705161/demo_final` | GitHub → Settings → Collaborators and teams / Fork |
| Push в `main` | доставить DAG в Airflow | `git push origin main` |
| Дождаться git-sync 60 c | подтянуть коммит в под dag-processor | автоматически |
| Снять DAG с паузы | без этого DAG не запускается | `airflow dags unpause weather_15min_pipeline` |
| Перезапуск пода dag-processor | если новый DAG не появился после sync | `kubectl -n demo delete pod <dag-processor>` |
| Перезапуск scheduler | если появился `DagNotFound`/не берёт run | `kubectl -n demo rollout restart deploy/demo-airflow-main-scheduler` |
| Перезапуск/удаление старого SparkApplication | при ретраях с тем же именем | делает сам DAG (`_delete_if_exists`), вручную не нужно |

Настройка `dagsGitSync` в Release (если переключать Airflow на другой репозиторий/ветку) делается
преподавателем/админом:

```bash
kubectl -n demo patch release demo-airflow --type merge -p '{
  "spec": {"parameters": {"dagsGitSync": {
    "repo": "https://github.com/m1705161/demo_final.git",
    "branch": "main", "ref": "main",
    "subPath": "airflow/dags", "depth": 1, "period": "60s"
  }}}
}'
# ожидать статус Release READY (~60 сек), затем pod dag-processor пересоздастся
```

---

## 6. Грабли, на которые мы наткнулись

1. **`paused=True` у нового DAG** — самый частый «зависший» `queued` run. Лечится `airflow dags unpause`.
2. **dag-processor не видит новый DAG** после git-sync — помог перезапуск пода dag-processor
   (а затем scheduler, если run не стартовал).
3. **Не коммитить `__pycache__`** — в репозиторий попали `.pyc` после локального `py_compile`;
   удалены коммитом и добавлены в `.gitignore`. В `.airflowignore` обязательно `spark_jobs/`,
   иначе Airflow пытается парсить Spark-скрипт как DAG-файл.
4. **Spark-скрипт в ConfigMap** — DAG сам читает файл из репозитория (рядом с DAG) и кладёт его в
   ConfigMap `weather-pipeline-code`. Если меняете скрипт — просто коммитите в `main`; DAG при
   каждом запуске перезаписывает ConfigMap. Старые worker-поды могут использовать снимок DAG'ов,
   поэтому после push дождитесь git-sync или перезапустите неудачный run.
5. **Ошибка `ingestion_ts cannot be resolved`** в dds — в raw колонка называется `ingest_ts`,
   а в dds-таблице `ingestion_ts`. В скрипте перед MERGE обязательно явное переименование:
   `F.col("ingest_ts").alias("ingestion_ts")`.
6. **Polaris token endpoint** принимает `client_credentials` из secret'а `creds-demo-polaris-root`;
   в curl используйте `--data-urlencode` (иначе спецсимволы в `client_secret` ломают форму).
7. **Trino UI / JDBC** — пользовательские токены не всегда подходят для Trino REST JWT
   (у user-токена нет claim `client_id`, который ждёт Trino). В UI логиньтесь через OAuth2 SSO;
   из DBeaver — `externalAuthentication=true`, `SSL=true`, `SSLVerification=NONE`
   (см. `dbeaver.md`).
8. **S3 endpoint** — из подов используем внутренний HTTP
   `http://storage-s3.default.svc.cluster.local:8333` (без TLS и самоподписанных сертификатов),
   хотя в Trino настроен внешний HTTPS endpoint.
9. **Права SparkOperator** — DAG работает под SA пода Airflow `demo-airflow-main-worker`, но
   создавать ConfigMap/SparkApplication и читать секреты ему позволяет Role `spark-role`
   (привязка к группе `system:serviceaccounts:demo`). Если убрать это право — submit упадёт с 403.
10. **Секреты не в коде** — DAG читает `creds-demo-polaris-root` и `creds-examples-s3` через
    Kubernetes API в рантайме. В публичный репозиторий секреты не попадают.

---

## 7. Ограничения учебного примера (что осознанно упрощено)

- Используется root-креденшел Polaris (`creds-demo-polaris-root`) — для демо удобно, но в проде
  нужен отдельный сервис-принципал с минимальными правами на нужные namespace'ы.
- Схема `raw`/`dds`/`ods`/`dm` — общие имена в warehouse `demo`. Если несколько студентов делают
  свои пайплайны, лучше использовать префиксы: `raw_<login>`, `dm_<login>` и т.п.
- Нет алертинга, retry-политик Spark сверх одного retry Airflow и quarantine-слоя для отбракованных
  записей (сейчас счётчик `rejected` только логируется).
- API Open-Meteo — бесплатный публичный; при недоступности задача упадёт после 3 попыток (это
  ожидаемо, следующий запуск через 15 минут подхватит свежие данные; в dds исторические данные
  сохраняются, в ods/dm пересчёт идёт по dds).

---

## 8. Быстрый чек-лист «повторить с нуля»

- [ ] Есть доступ к `m1705161/demo_final` (collaborator или fork+PR).
- [ ] В репозитории лежат `airflow/dags/weather_15min_pipeline.py`,
      `airflow/dags/spark_jobs/weather_etl_job.py`, `airflow/dags/.airflowignore` (`spark_jobs/`).
- [ ] `.gitignore` содержит `__pycache__/` и `*.pyc`.
- [ ] `python3 -m py_compile` проходит; push в `main`.
- [ ] Через 60 сек файлы видны в `/opt/airflow/dags/repo/airflow/dags/` пода dag-processor.
- [ ] `airflow dags list-import-errors` пуст; `airflow dags list | grep weather` показывает DAG.
- [ ] При необходимости — перезапуск пода dag-processor / scheduler.
- [ ] `airflow dags unpause weather_15min_pipeline`.
- [ ] Trigger/manual run или ожидание слота `*/15`; все 5 задач `success`.
- [ ] В Polaris есть 4 таблицы; в Trino читаются `iceberg.dm.weather_city_hourly` и др.
