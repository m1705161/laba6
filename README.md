# Как студенту добавить DAG в Airflow (репозиторий `m1705161/demo_final`)

## Как это устроено

- Airflow в демо-проекте (`demo-airflow`) не хранит DAG'и в базе — он тянет их из GitHub-репозитория
  `https://github.com/m1705161/demo_final.git` (ветка `main`, папка `airflow/dags`).
- В поде `demo-airflow-main-dag-processor` работает sidecar `git-sync` с периодом 60 секунд:
  каждый коммит в `main` попадает в Airflow примерно через 30–60 секунд.
- Airflow UI: https://airflow-demo.okdp.83.166.237.128.nip.io (вход через Keycloak).
- Репозиторий **публичный** (кластер клонирует его по HTTPS без ключей), но пушить в него
  могут только те, у кого есть права на запись.

См. также: [`weather-pipeline-example.md`](./weather-pipeline-example.md) — полностью разобранный пример пайплайна
`raw → dds → ods → dm` каждые 15 минут (Open-Meteo → S3 → Spark → Iceberg/Polaris) с пошаговым повторением;
[`spark-dag-example.md`](./spark-dag-example.md) — минимальный DAG, который запускает SparkApplication (Spark Pi)
из Airflow; [`jupyterhub-spark-trino-example.md`](./jupyterhub-spark-trino-example.md) — ноутбук JupyterHub:
PySpark + Trino (bronze → Iceberg/Polaris → Trino → график);
[`jupyterhub-ml-dm-mart-example.md`](./jupyterhub-ml-dm-mart-example.md) — ноутбук JupyterHub с ML: DDS-витрина
через Trino → scikit-learn → ДМ-витрина в Iceberg → визуализация;
[`trino-iceberg.md`](./trino-iceberg.md) — как студенту подключиться к Trino и создать схему
в Iceberg-каталоге (Polaris); [`dbeaver.md`](./dbeaver.md) — как подключиться к Trino из DBeaver
(SSL + OAuth2 SSO через `externalAuthentication=true`).

## Кто может открыть Pull Request и что разрешить для мержа

### Pull Request может открыть любой

Для **публичного** репозитория никаких настроек включать не нужно: любой пользователь GitHub может
сделать **Fork** `m1705161/demo_final`, закоммитить свой DAG в форк и нажать
**Contribute → Open pull request** в `main` исходного репозитория.

Сценарий «студенты присылают PR, мержит преподаватель» работает сразу:
- студент форкает репозиторий → коммитит DAG в `airflow/dags/` → открывает PR в `main`;
- преподаватель (владелец) нажимает **Merge pull request**;
- коммит попадает в `main` → Airflow подхватывает DAG через ~1 минуту.

### Кто может мержить PR или пушить в `main`

Чтобы человек мог **сам мержить PR или пушить напрямую в `main`**, ему нужно право записи:

**Settings** → **Collaborators and teams** → **Add people** → GitHub-username → выбрать роль:

| Роль | Что может |
|---|---|
| **Read** | Только читать (для публичного репо и так доступно всем) |
| **Triage** | Работа с issues/PR (метки, назначение, закрытие), **но не может мержить код и пушить** |
| **Write** | Может пушить в `main`, создавать ветки и **мержить PR** |
| **Maintain** | То же + часть настроек репозитория |
| **Admin** | Полный контроль, включая collaborators и удаление репозитория |

После приглашения пользователь должен его принять: письмо на почту или
https://github.com/notifications → **Accept invitation**.

### Опционально: запретить прямой push (только через PR)

**Settings** → **Branches** → **Add branch protection rule** → имя ветки `main`:
- включить **Require a pull request before merging** — тогда даже коллабораторы с правом Write
  смогут добавлять DAG только через PR (прямой `git push` в `main` будет отклонён);
- при необходимости **Require approvals** (например, 1) — PR должен одобрить кто-то ещё.

Для Airflow ничего из этого не требуется — ему важен только итоговый коммит в `main`.

## Что нужно для push

Есть два варианта доступа. Выберите тот, который вам дал преподаватель.

### Вариант 1. Вы — коллаборатор репозитория (прямой push в `main`)

Владелец репозитория добавляет вас:

1. GitHub → репозиторий `m1705161/demo_final` → **Settings** → **Collaborators and teams** → **Add people**.
2. Вводит ваш GitHub-username (или email) → **Add**.
3. Вы принимаете приглашение: письмо на почту или https://github.com/notifications → **Accept invitation**.

После этого можно push. Аутентификация — любая из двух:

#### A. HTTPS + Personal Access Token (проще всего)

1. GitHub: **Settings** (личные) → **Developer settings** → **Personal access tokens** →
   **Fine-grained tokens** → **Generate new token**.
   - Repository access: **Only select repositories** → `m1705161/demo_final`.
   - Permissions: **Contents: Read and write**.
   - Скопируйте токен (один раз показывается).
2. Клонируйте и работайте:

```bash
git clone https://github.com/m1705161/demo_final.git
cd demo_final

# при первом push Git спросит логин (ваш GitHub username) и пароль —
# в качестве пароля вставьте Personal Access Token
```

Чтобы не вводить токен каждый раз:

```bash
git config credential.helper store   # сохранит токен в ~/.git-credentials (открытым текстом)
```

или для macOS: `git config credential.helper osxkeychain`.

#### B. SSH-ключ

```bash
ssh-keygen -t ed25519 -C "ваш@email"
cat ~/.ssh/id_ed25519.pub
```

Публичный ключ (строку целиком) добавить: GitHub → **Settings** → **SSH and GPG keys** → **New SSH key**.

Проверка:

```bash
ssh -T git@github.com
# Hi <username>! You've successfully authenticated...
```

Клонируем по SSH:

```bash
git clone git@github.com:m1705161/demo_final.git
```

### Вариант 2. Вы НЕ коллаборатор — работа через Fork + Pull Request

1. Откройте https://github.com/m1705161/demo_final → **Fork** (создастся копия в вашем аккаунте).
2. Клонируйте свой форк и добавьте файлы в `airflow/dags/`.
3. Закоммитьте и запушьте в **свой** форк (там вы владелец, права есть всегда).
4. В интерфейсе GitHub: **Contribute** → **Open pull request** → base: `m1705161/demo_final:main`.
5. Владелец репозитория принимает PR → коммит оказывается в `main` → DAG появляется в Airflow
   в течение ~минуты.

## Как добавить сам DAG

1. Перед работой всегда подтяните чужие изменения:

```bash
git pull --rebase origin main
```

2. Создайте файл в `airflow/dags/` с уникальным именем, например `airflow/dags/ivanov_first_dag.py`:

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

3. Коммит и push в `main`:

```bash
git add airflow/dags/ivanov_first_dag.py
git commit -m "Add ivanov_first_dag"
git push origin main
```

## Правила, чтобы ничего не сломать

- **Только ветка `main`** — Airflow синкает именно её; ветки и PR в форке сами не попадут в Airflow,
  пока не замержены в `main` исходного репозитория.
- **Файлы только в `airflow/dags/`** (это `dagsGitSync.subPath`).
- **Не редактируйте чужие DAG и не удаляйте файлы** — pull перед push обязателен;
  при конфликте: `git pull --rebase origin main` и разрешите конфликт в своём файле.
- **Уникальные `dag_id` и имена файлов** (лучше с фамилией/логином), иначе Airflow выдаст конфликт
  дубликата `dag_id`.
- **Никаких секретов** (пароли, токены, ключи) — репозиторий публичный.
- **Файлы-исключения**: в репо может быть `.airflowignore` (например, `test_*.py`, `*_test.py`, `*.md`,
  `spark_jobs/` игнорируются). Не называйте DAG-файлы так, иначе он не загрузится.
- **Python-зависимости** — только стандартная библиотека + то, что уже стоит в образе
  `apache/airflow:3.2.1`; тяжёлую логику лучше запускать через Spark/Jupyter, а не тянуть пакеты в DAG.
- DAG должен импортироваться без ошибок (не выполнять тяжёлый код на верхнем уровне файла).

## Как проверить, что DAG появился

1. Подождать 1–2 минуты после push.
2. Открыть Airflow UI: https://airflow-demo.okdp.83.166.237.128.nip.io → **Dags** → найти свой
   `dag_id` → **Trigger**.
3. Если DAG не появился или «Import Error»: смотреть логи dag-processor (у студента прав kubectl нет —
   попросить преподавателя):

```bash
kubectl -n demo logs -l component=dag-processor -c dag-processor --tail=200 | grep -i error
```

4. Локальная проверка синтаксиса перед push:

```bash
python -m py_compile airflow/dags/ivanov_first_dag.py
```

## Частые проблемы

| Симптом | Причина / решение |
|---|---|
| `remote: Permission to m1705161/demo_final.git denied` | Вы не коллаборатор — попросите добавить или работайте через Fork + PR |
| `Authentication failed` при HTTPS | Используется пароль от GitHub вместо Personal Access Token — создайте PAT с правом Contents: Read and write |
| `ssh: Permission denied (publickey)` | Ключ не добавлен в GitHub или неправильный ключ: проверьте `ssh -T git@github.com` и `~/.ssh/config` |
| `rejected ... (fetch first)` при push | Кто-то уже запушил: `git pull --rebase origin main`, затем `git push` |
| DAG не появился через 2 минуты | Файл не в `airflow/dags/`, имя попадает под `.airflowignore`, ошибка импорта или дубль `dag_id` |
| DAG в статусе Import Error | Синтаксическая ошибка или несуществующий импорт; проверьте `python -m py_compile` и логиdag-processor |
| Не вижу DAG в UI | Убедитесь, что коммит в `main` репозитория `m1705161/demo_final` (не в форке/ветке) |
