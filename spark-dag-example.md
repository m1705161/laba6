# Учебный пример: DAG с Spark (Airflow → SparkApplication на Spark Pi)

Пример показывает минимальный рабочий DAG, который из Airflow запускает задание Spark в Kubernetes:
создаёт ресурс `SparkApplication` (Spark Operator), ждёт его завершения и падает, если Spark-job упал.

Этот же приём используется в «боевом» примере [`weather-pipeline-example.md`](./weather-pipeline-example.md),
но там через `SparkApplication` запускается собственный Python-скрипт из ConfigMap. Здесь — самый короткий
вариант без ConfigMap и без собственного кода: встроенный пример `SparkPi` из поставки Spark.

---

## 1. Как это устроено на стенде

| Что | Значение / где смотреть |
|---|---|
| Airflow UI | https://airflow-demo.okdp.83.166.237.128.nip.io (вход через Keycloak) |
| Репозиторий с DAG'ами | `https://github.com/m1705161/demo_final`, ветка `main`, папка `airflow/dags` |
| Как DAG попадает в Airflow | sidecar `git-sync` в поде `demo-airflow-main-dag-processor`, синк раз в ~60 секунд |
| Namespace | `demo` (DAG берёт его из `/var/run/secrets/kubernetes.io/serviceaccount/namespace`) |
| Оператор Spark | CRD `sparkapplications.sparkoperator.k8s.io/v1beta2` |
| Образ Spark | `quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17` |
| ServiceAccount для Spark | `spark` (у него есть права создавать executor-поды в `demo`) |
| Версия Airflow | 3.2.1 (в DAG используется `airflow.providers.standard.operators.python.PythonOperator`) |

`SparkApplication` создаётся из DAG через Python-клиент Kubernetes
(`kubernetes.client.CustomObjectsApi`), потому что внутри пода Airflow уже есть service-account токен
и доступ к Kubernetes API. Никакие секреты и kubeconfig в DAG не нужны.

---

## 2. Код DAG

Создайте в репозитории `m1705161/demo_final` файл `airflow/dags/<ваш_логин>_spark_pi.py`
(в коде ниже замените `<ваш_логин>` в имени файла и `ivanov_spark_pi_midnight` в `dag_id` на свои,
чтобы не было конфликта с другими студентами):

```python
"""Submit and monitor a Spark Pi SparkApplication from Airflow."""

from __future__ import annotations

import os
import re
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException


def _current_namespace() -> str:
    """Namespace of the pod this task runs in, empty outside a cluster."""
    try:
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            return f.read().strip()
    except OSError:
        return ""


SPARK_IMAGE = "quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17"
SPARK_MAIN_APP = "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.6.jar"
SPARK_MAIN_CLASS = "org.apache.spark.examples.SparkPi"
NAMESPACE = os.getenv("AIRFLOW_NAMESPACE") or _current_namespace() or "default"


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}


def _safe_k8s_name(prefix: str, suffix: str, max_len: int = 63) -> str:
    normalized = re.sub(r"[^a-z0-9-]", "-", f"{prefix}-{suffix}".lower()).strip("-")
    return normalized[:max_len].rstrip("-")


def submit_and_wait_spark_pi(run_id: str, timeout_seconds: int = 900) -> str:
    config.load_incluster_config()
    api = client.CustomObjectsApi()

    app_name = _safe_k8s_name("spark-pi", run_id)

    body = {
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {"name": app_name, "namespace": NAMESPACE},
        "spec": {
            "type": "Scala",
            "mode": "cluster",
            "image": SPARK_IMAGE,
            "imagePullPolicy": "IfNotPresent",
            "mainClass": SPARK_MAIN_CLASS,
            "mainApplicationFile": SPARK_MAIN_APP,
            "sparkVersion": "3.5.6",
            "restartPolicy": {"type": "Never"},
            "timeToLiveSeconds": 600,
            "driver": {
                "cores": 1,
                "memory": "512m",
                "serviceAccount": "spark",
                "labels": {"version": "3.5.6"},
            },
            "executor": {
                "cores": 1,
                "instances": 1,
                "memory": "512m",
                "labels": {"version": "3.5.6"},
            },
        },
    }

    try:
        api.delete_namespaced_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=NAMESPACE,
            plural="sparkapplications",
            name=app_name,
        )
        time.sleep(3)
    except ApiException as exc:
        if exc.status != 404:
            raise

    api.create_namespaced_custom_object(
        group="sparkoperator.k8s.io",
        version="v1beta2",
        namespace=NAMESPACE,
        plural="sparkapplications",
        body=body,
    )

    deadline = time.time() + timeout_seconds
    last_state = "PENDING"
    while time.time() < deadline:
        app = api.get_namespaced_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=NAMESPACE,
            plural="sparkapplications",
            name=app_name,
        )
        last_state = (
            app.get("status", {})
            .get("applicationState", {})
            .get("state", "PENDING")
        )
        if last_state == "COMPLETED":
            return f"SparkApplication {app_name} completed successfully"
        if last_state in {"FAILED", "SUBMISSION_FAILED", "UNKNOWN"}:
            raise RuntimeError(f"SparkApplication {app_name} failed with state={last_state}")
        time.sleep(10)

    raise TimeoutError(
        f"SparkApplication {app_name} did not complete within {timeout_seconds}s "
        f"(last_state={last_state})"
    )


with DAG(
    dag_id="ivanov_spark_pi_midnight",
    default_args=default_args,
    description="Run Spark Pi via SparkApplication once a day at midnight UTC",
    schedule="0 0 * * *",
    catchup=False,
    tags=["spark", "example", "okdp"],
) as dag:
    run_spark_pi = PythonOperator(
        task_id="submit_and_wait_spark_pi",
        python_callable=submit_and_wait_spark_pi,
        op_kwargs={"run_id": "{{ run_id }}"},
    )
```

Что важно в коде:

- `NAMESPACE` читается из service-account пода, поэтому DAG не привязан к конкретному namespace.
- `mainApplicationFile` начинается с `local://` — это файл **внутри образа Spark**.
  `spark-examples_2.12-3.5.6.jar` уже лежит в образе `quay.io/okdp/spark-py:spark-3.5.6-...`.
- `driver.serviceAccount: spark` — под драйвера создаётся с этим service-account, чтобы Spark Operator
  мог создать executor-поды в `demo`.
- Функция сама удаляет старый `SparkApplication` с тем же именем (если он остался) и затем создаёт новый —
  повторный запуск DAG не падает на `AlreadyExists`.
- Цикл ждёт состояние `COMPLETED` и превращает `FAILED`/`SUBMISSION_FAILED` в ошибку задачи Airflow.

---

## 3. Как добавить и запустить

1. Склонируйте репозиторий и подтяните изменения:

```bash
git clone https://github.com/m1705161/demo_final.git
cd demo_final
git pull --rebase origin main
```

2. Положите DAG в `airflow/dags/<ваш_логин>_spark_pi.py`, заменив `<ваш_логин>` в имени файла и `dag_id`.
3. Проверьте синтаксис локально:

```bash
python -m py_compile airflow/dags/<ваш_логин>_spark_pi.py
```

4. Закоммитьте и запушьте в `main` (или откройте Pull Request — см. [`README.md`](./README.md)):

```bash
git add airflow/dags/<ваш_логин>_spark_pi.py
git commit -m "Add <ваш_логин> spark pi DAG"
git push origin main
```

5. Подождите ~1 минуту и откройте Airflow UI:
   https://airflow-demo.okdp.83.166.237.128.nip.io → **Dags** → найдите свой `dag_id`.
6. Нажмите **Trigger**. Расписание `0 0 * * *` означает, что автоматически DAG будет запускаться раз в сутки
   в полночь UTC; для проверки достаточно ручного запуска.
7. Откройте задачу `submit_and_wait_spark_pi` → **Logs**. В успешном логе будет строка вида:

```text
SparkApplication spark-pi-... completed successfully
```

8. Если у вас есть `kubectl` (у преподавателя/администратора), ход выполнения можно смотреть так:

```bash
kubectl -n demo get sparkapplications
kubectl -n demo get pods -l sparkoperator.k8s.io/app-name=<имя_sparkapplication>
kubectl -n demo logs <имя_sparkapplication>-driver -c spark-kubernetes-driver --tail=100
```

Через `timeToLiveSeconds: 600` завершённый `SparkApplication` и его поды автоматически удаляются через 10 минут.

---

## 4. Ожидаемый результат

- DAG зелёный, задача `submit_and_wait_spark_pi` в статусе **Success**.
- В логе задачи — `SparkApplication ... completed successfully`.
- В логе драйвера Spark — вычисленное приближение числа π (`Pi is roughly 3.14...`).
- В `kubectl -n demo get sparkapplications` во время выполнения виден ресурс в состоянии `RUNNING`,
  затем `COMPLETED`.

Типичное время запуска — от 30 секунд до 1–2 минут (создание драйвера, executor'а и выполнение задачи).

---

## 5. Если нужен свой Python-скрипт на Spark

Для реального ETL обычно нужен собственный скрипт, а не Scala-пример. В этом репозитории так сделан
пайплайн `weather_15min_pipeline` (см. [`weather-pipeline-example.md`](./weather-pipeline-example.md)).
Ключевые отличия от Spark Pi:

- скрипт кладётся рядом с DAG в `airflow/dags/spark_jobs/<job>.py`;
- DAG публикует его в ConfigMap в namespace `demo` и монтирует в под драйвера;
- в `SparkApplication` указывается:

```python
"type": "Python",
"mode": "cluster",
"image": "quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17",
"mainApplicationFile": "local:///opt/spark/app/<job>.py",
"arguments": ["--layer", "dds"],
"sparkConf": {...},
"volumes": [{"name": "etl-script", "configMap": {"name": "weather-pipeline-code"}}],
"driver": {
    "serviceAccount": "spark",
    "volumeMounts": [{"name": "etl-script", "mountPath": "/opt/spark/app"}],
    "envSecretKeyRefs": {...},
},
```

- секреты (S3-ключи, OAuth2-клиент Polaris) не хранятся в коде: DAG читает их из Kubernetes Secret
  и передаёт в `sparkConf`/`envSecretKeyRefs`;
- `.airflowignore` должен исключать подпапку `spark_jobs/`, чтобы Airflow не пытался парсить
  вспомогательные скрипты как DAG-файлы.

---

## 6. Частые ошибки

| Симптом | Причина / решение |
|---|---|
| DAG не появился в UI через 2 минуты | Файл не в `airflow/dags/`, имя попало под `.airflowignore`, синтаксическая ошибка или дубль `dag_id` |
| `Import Error` у DAG | Неверный импорт или синтаксис; проверьте `python -m py_compile` и логи `dag-processor` |
| Задача висит долго | Spark Operator создаёт поды; посмотрите `kubectl -n demo get pods` и логи драйвера |
| `SparkApplication ... failed with state=FAILED` | Смотрите лог драйвера: `<app>-driver`, контейнер `spark-kubernetes-driver` |
| `Forbidden` при создании подов Spark | У Spark-подов должен быть `serviceAccount: spark`; его права выданы в namespace `demo` |
| `AlreadyExists` для SparkApplication | Используйте код с удалением старого ресурса перед созданием или уникальное имя на запуск |
| Конфликт с другим студентом | Сделайте уникальными имя файла и `dag_id`; не редактируйте чужие DAG'и |
