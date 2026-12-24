# Как студенту подключиться к Trino и создать схему в Iceberg-каталоге

## 1. Подключение к Trino

Trino доступен по OAuth/SSO Keycloak — отдельный пароль не нужен, используется тот же логин/пароль студента.

### Вариант A. Trino UI (браузер) — основной способ

1. Открыть https://trino-demo.okdp.83.166.237.128.nip.io/ui/ (или просто `https://trino-demo.okdp.83.166.237.128.nip.io/` — редирект в UI).
2. Войти через Keycloak (ваш студенческий логин и пароль).
3. В SQL-редакторе выполнять запросы. Слева в дереве видны каталоги и схемы.

### Вариант B. Superset SQL Lab

1. https://superset-demo.okdp.83.166.237.128.nip.io/ → вход через SSO.
2. **SQL** → **SQL Lab**.
3. Выбрать базу данных:
   - `trino-silver` — каталог `silver` (Iceberg);
   - `trino-gold` — каталог `gold` (Iceberg);
   - `trino-bronze` — каталог `bronze` (Hive/parquet).
4. Выполнять SQL. Доступ проверяется от вашего пользователя (impersonation).

### Вариант C. JupyterHub / Python

В ноутбуках из `okdp-examples` уже есть готовые примеры подключения к Trino. Для произвольного Python-скрипта
потребуется OAuth-токен Keycloak; проще для начала использовать Trino UI или Superset.

## 2. Каталоги Trino

| Каталог | Тип | Где хранит данные | Назначение |
|---|---|---|---|
| `bronze` | Hive Metastore + S3 parquet | `s3://bronze` | сырые данные (NYC TLC), внешние таблицы `bronze.nyc_tlc.*` |
| `silver` | Iceberg REST (Polaris, warehouse `silver`) | `s3://silver` | очищенные/проверенные таблицы |
| `gold` | Iceberg REST (Polaris, warehouse `gold`) | `s3://gold` | витрины для аналитики |
| `iceberg` | Iceberg REST (Polaris, warehouse `demo`) | `s3://lakehouse/demo` | песочница/пример каталога `demo` |
| `tpch`, `tpcds` | тестовые | — | учебные наборы для тренировки SQL |

Iceberg-каталоги (`silver`, `gold`, `iceberg`) работают через Apache Polaris; таблицы видны в Polaris Console
(https://polaris-console-demo.okdp.83.166.237.128.nip.io/) и в Superset через Trino.

## 3. Создать схему (namespace) в Iceberg-каталоге

В Trino «схема» = namespace в Polaris. Пример для каталога `silver`:

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM silver;

-- имя схемы делайте уникальным: фамилия или логин, латиница в нижнем регистре
CREATE SCHEMA IF NOT EXISTS silver.ivanov;

SHOW SCHEMAS FROM silver;
```

То же самое для других каталогов:

```sql
CREATE SCHEMA IF NOT EXISTS gold.ivanov;
CREATE SCHEMA IF NOT EXISTS iceberg.ivanov;
```

Правила именования: `[a-z0-9_]`, только нижний регистр, без пробелов и дефисов; имя должно быть уникальным
(добавляйте фамилию/логин, например `silver.ivanov_etl`). Схема создаётся с location `s3://<warehouse>/<schema>/`.

## 4. Создать таблицу в своей схеме (проверка, что всё работает)

```sql
CREATE SCHEMA IF NOT EXISTS silver.ivanov;

CREATE TABLE silver.ivanov.yellow_sample AS
SELECT *
FROM bronze.nyc_tlc.yellow
LIMIT 10000;

SHOW TABLES FROM silver.ivanov;
SELECT count(*) FROM silver.ivanov.yellow_sample;
SELECT * FROM silver.ivanov.yellow_sample LIMIT 5;
```

Дальше можно делать `INSERT INTO`, `CREATE TABLE ... AS SELECT` между `bronze` → своей схемой `silver` → `gold`.

## 5. Проверить схему в Polaris Console

1. https://polaris-console-demo.okdp.83.166.237.128.nip.io/ → SSO.
2. Каталог `silver` → namespace `ivanov` → ваши таблицы.

## 6. Удалить свою схему (если нужно пересоздать)

```sql
DROP TABLE IF EXISTS silver.ivanov.yellow_sample;
DROP SCHEMA silver.ivanov;
```

`DROP SCHEMA` работает только для пустой схемы: сначала удалите/перенесите таблицы.

## 7. Права и ограничения

- Студент имеет полный доступ: в Keycloak роль `student` → `platform_admin`, `polaris_catalog_admin`,
  `polaris_service_admin`.
- Trino не настраивает разграничение доступа (access-control выключен): любой аутентифицированный
  пользователь может выполнять SQL и создавать схемы/таблицы.
- Iceberg-каталоги Trino ходят в Polaris под сервисным root-принципалом (`creds-demo-polaris-root`),
  поэтому создание схемы через Trino работает так же, как напрямую через Polaris API (проверено:
  создание namespace в `silver` проходит успешно).
- **Общий проект `demo`**: не удаляйте и не изменяйте чужие схемы/таблицы; используйте уникальные имена
  с фамилией/логином. Ошибочный `DROP SCHEMA` невозможен для непустой схемы, но `DROP TABLE`/`DROP SCHEMA CASCADE`
  могут удалить чужие данные — будьте аккуратны.
- Если в каталоге `silver`/`gold` пусто — это нормально: схемы и таблицы создают сами студенты.
