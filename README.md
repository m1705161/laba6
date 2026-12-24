# Как студенту добавить свой DAG в Airflow

## Как это устроено

- Airflow не хранит DAG'и у себя — он сам подтягивает их из GitHub-репозитория
  `https://github.com/m1705161/demo_final.git` (ветка `main`, папка `airflow/dags`).
- Изменение доезжает до Airflow примерно за 1 минуту (git-sync каждые 60 секунд).
- Airflow UI: https://airflow-demo.okdp.83.166.237.128.nip.io (вход через Keycloak).

Другие примеры лежат рядом:
- [`weather-pipeline-example.md`](./weather-pipeline-example.md) — полный пайплайн `raw → dds → ods → dm`;
- [`spark-dag-example.md`](./spark-dag-example.md) — DAG, который запускает Spark;
- [`jupyterhub-spark-trino-example.md`](./jupyterhub-spark-trino-example.md) и
  [`jupyterhub-ml-dm-mart-example.md`](./jupyterhub-ml-dm-mart-example.md) — ноутбуки JupyterHub;
- [`jupyterhub_spark_trino_demo.ipynb`](./jupyterhub_spark_trino_demo.ipynb) — выполненный ноутбук JupyterHub (PySpark + Trino, с результатами);
- [`trino-iceberg.md`](./trino-iceberg.md) — подключение к Trino и создание схемы;
- [`dbeaver.md`](./dbeaver.md) — подключение к Trino из DBeaver.

## Что сделать (по шагам)

### Шаг 1. Забери свежую версию кода

```bash
git clone git@github.com:m1705161/demo_final.git
cd demo_final
git pull --rebase origin main
```

### Шаг 2. Напиши свой DAG

Создай файл в `airflow/dags/` с уникальным именем, например `airflow/dags/ivanov_first_dag.py`:

```python
from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


def hello():
    print("Hello from student DAG on OKDP")


with DAG(
    dag_id="ivanov_first_dag",          # уникальный, с фамилией
    start_date=datetime(2026, 1, 1),
    schedule="@daily",                  # или None / cron
    catchup=False,
    tags=["student"],
) as dag:
    PythonOperator(task_id="hello", python_callable=hello)
```

Перед заливкой проверь, что файл без ошибок:

```bash
python -m py_compile airflow/dags/ivanov_first_dag.py
```

### Шаг 3. Залей код в репозиторий

Есть два пути — какой из них твой, подскажет преподаватель.

#### Путь A. У тебя есть доступ на запись (преподаватель добавил тебя в репозиторий)

```bash
git add airflow/dags/ivanov_first_dag.py
git commit -m "Add ivanov_first_dag"
git push origin main
```

#### Путь B. Доступа на запись нет — работай через форк

1. Открой https://github.com/m1705161/demo_final → **Fork** (появится копия в твоём аккаунте).
2. Клонируй **свой** форк, добавь файл в `airflow/dags/`, закоммить и запушь в свой форк.
3. На GitHub: **Contribute** → **Open pull request** → base: `m1705161/demo_final:main`.
4. Преподаватель примет пул-реквест → код попадёт в `main` → DAG появится в Airflow через ~1 минуту.

### Шаг 4. Проверь, что DAG появился

1. Подожди 1–2 минуты.
2. Открой Airflow UI → **Dags** → найди свой `dag_id` → **Trigger**.

Если DAG не появился или в статусе **Import Error** — смотри «Частые проблемы» ниже.

## Правила, чтобы ничего не сломать

- **Только ветка `main` и только папка `airflow/dags/`** — Airflow следит именно за ними.
- **Уникальный `dag_id` и имя файла** — добавь фамилию/логин, иначе будет конфликт.
- **Не трогай чужие DAG** и всегда делай `git pull --rebase origin main` перед `push`.
- **Никаких паролей, токенов, ключей в коде** — репозиторий публичный.
- **Только стандартные библиотеки Python** (то, что уже есть в образе `apache/airflow:3.2.1`);
  тяжёлую работу выноси в Spark/Jupyter, а не тяни пакеты в DAG.
- Файл не должен попадать под `.airflowignore` (например, `spark_jobs/` и `test_*.py` игнорируются).

## Частые проблемы

| Симптом | Что делать |
|---|---|
| `Permission denied` при `push` | У тебя нет доступа на запись — работай через форк (Путь B) или попроси преподавателя добавить тебя |
| `Authentication failed` (HTTPS) | Нужен токен (Personal Access Token), а не пароль от GitHub |
| `Permission denied (publickey)` | SSH-ключ не добавлен в GitHub: проверь `ssh -T git@github.com` |
| `rejected ... (fetch first)` | Кто-то уже запушил: `git pull --rebase origin main`, затем `git push` |
| DAG не появился через 2 минуты | Файл не в `airflow/dags/`, попадает под `.airflowignore`, ошибка импорта или дубль `dag_id` |
| DAG в статусе Import Error | Ошибка в синтаксисе или импорте: проверь `python -m py_compile` |
| Не вижу DAG в UI | Коммит должен быть в `main` репозитория `m1705161/demo_final`, а не в форке/ветке |
