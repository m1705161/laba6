# Учебный пример: JupyterHub — ML и витрина ДМ из DDS через Trino в Iceberg

Пример показывает полный учебный цикл аналитика/ML-инженера в JupyterHub на стенде OKDP:

1. читает **готовую DDS-витрину** `iceberg.dds.weather_observations` через **Trino** (Python + SQLAlchemy);
2. обучает простую ML-модель (линейная регрессия, `scikit-learn`);
3. считает прогнозы и остатки по каждой строке DDS;
4. записывает результат в **ДМ-витрину** `iceberg.dm.<ваш_логин>_weather_ml_predictions`
   через тот же Trino в **Iceberg-каталог Polaris**;
5. читает записанную ДМ-витрину обратно и строит графики «факт vs прогноз» и ошибку по городам.

Почему Trino: в каталоге Trino `iceberg` уже настроен доступ к Iceberg REST-каталогу Polaris
(warehouse `demo`) и к S3 `s3://lakehouse/demo`; ноутбук аутентифицируется в Trino JWT-токеном
JupyterHub (`access_token()`), а SQL-запросы читают и пишут Iceberg-таблицы. Отдельно настраивать
Spark-каталог `iceberg` для этого примера не нужно.

---

## 1. Что уже есть на стенде

| Что | Значение |
|---|---|
| JupyterHub | https://jupyterhub-demo.okdp.83.166.237.128.nip.io |
| Профиль для примера | **PySpark** (там уже есть `pyspark`, `scikit-learn`, `pandas`, `altair`, `trino`, `sqlalchemy`; для ML без Spark подойдёт и Scientific Python/Data Science, но проверьте наличие пакетов) |
| Trino | https://trino-demo.okdp.83.166.237.128.nip.io/ (UI); из ноутбука — `trino-demo.okdp.83.166.237.128.nip.io` |
| Каталог Trino | `iceberg` → Polaris REST, warehouse `demo`, данные в `s3://lakehouse/demo` |
| DDS-витрина | `iceberg.dds.weather_observations` |
| DDS pipeline | `weather_15min_pipeline` в Airflow, см. [`weather-pipeline-example.md`](./weather-pipeline-example.md) |
| Готовая ДМ-витрина пайплайна | `iceberg.dm.weather_city_hourly` (часовая агрегация по городам) |
| ODS-витрина | `iceberg.ods.weather_city_current` |

### Схема DDS `iceberg.dds.weather_observations`

| Колонка | Тип | Смысл |
|---|---|---|
| `city` | string | `moscow`, `saint-petersburg`, `novosibirsk` |
| `latitude`, `longitude`, `timezone` | double/string | координаты и таймзона источника |
| `observed_at` | timestamp(6) with time zone | время наблюдения (UTC) |
| `temperature_c` | double | температура воздуха, °C |
| `apparent_temperature_c` | double | ощущаемая температура, °C |
| `relative_humidity_pct` | int | относительная влажность, % |
| `precipitation_mm`, `rain_mm`, `snowfall_cm` | double | осадки |
| `weather_code` | int | WMO-код погоды |
| `cloud_cover_pct` | int | облачность, % |
| `surface_pressure_hpa` | double | давление, гПа |
| `wind_speed_kmh`, `wind_direction_deg` | double/int | ветер |
| `ingestion_ts`, `source` | timestamp/string | метаданные загрузки |

На момент составления примера в DDS 21 строка: 3 города × 7 наблюдений каждые 15 минут
(14:45–16:15 UTC). Для демонстрации ML этого достаточно; для реального прогноза нужно накопить
историю (запускайте `weather_15min_pipeline` по расписанию и/или расширьте выборку).

Проверить наполнение DDS можно в Trino UI или в ноутбуке:

```sql
SELECT city, count(*) AS rows, min(observed_at), max(observed_at)
FROM iceberg.dds.weather_observations
GROUP BY city
ORDER BY city;
```

Если таблица пуста — запустите DAG `weather_15min_pipeline` в Airflow и подождите завершения задач.

---

## 2. Ноутбук: пошагово

Откройте JupyterLab и создайте ноутбук (профиль **PySpark**). Выполняйте ячейки по порядку.

### Ячейка 1. Импорты и подключение к Trino

```python
import re

import numpy as np
import pandas as pd
import altair as alt

from trino.auth import JWTAuthentication
from sqlalchemy import create_engine

from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import train_test_split

TRINO_HOST = "trino-demo.okdp.83.166.237.128.nip.io"

engine = create_engine(
    f"trino://{me()}@{TRINO_HOST}/iceberg/dds",
    connect_args={
        "http_scheme": "https",
        "verify": False,
        "auth": JWTAuthentication(access_token()),
    },
)

print("Пользователь:", me())
```

`me()` и `access_token()` уже заданы в окружении JupyterHub: токен — это OIDC access token
пользователя из Keycloak, он передаётся в Trino как JWT bearer. `verify=False` — из-за
самоподписанного сертификата учебного ingress-домена.

### Ячейка 2. Читаем DDS-витрину

```python
DDS_SQL = """
SELECT
    city,
    observed_at,
    temperature_c,
    apparent_temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    cloud_cover_pct,
    surface_pressure_hpa,
    wind_speed_kmh,
    wind_direction_deg
FROM iceberg.dds.weather_observations
ORDER BY city, observed_at
"""

dds = pd.read_sql(DDS_SQL, engine)
dds["observed_at"] = pd.to_datetime(dds["observed_at"], utc=True)

print("Строк в DDS:", len(dds))
print(dds["city"].value_counts().to_dict())
dds.head(10)
```

### Ячейка 3. Подготовка признаков и обучение модели

Учебная задача: предсказать температуру воздуха `temperature_c` по ощущаемой температуре, влажности,
облачности, давлению и скорости ветра. Это демонстрация ML-пайплайна, а не production-прогноз погоды.

```python
FEATURES = [
    "apparent_temperature_c",
    "relative_humidity_pct",
    "cloud_cover_pct",
    "surface_pressure_hpa",
    "wind_speed_kmh",
]
TARGET = "temperature_c"

data = dds.dropna(subset=FEATURES + [TARGET]).copy()

X = data[FEATURES]
y = data[TARGET]

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.25, random_state=42
)

model = LinearRegression()
model.fit(X_train, y_train)

y_pred_test = model.predict(X_test)

print("Обучающих строк:", len(X_train), "| тестовых:", len(X_test))
print("MAE на тесте, °C:", round(mean_absolute_error(y_test, y_pred_test), 3))
print("R2 на тесте:", round(r2_score(y_test, y_pred_test), 3))

coefs = pd.DataFrame({"feature": FEATURES, "coef": np.round(model.coef_, 3)})
print("Свободный член:", round(float(model.intercept_), 3))
coefs
```

Для маленькой выборки (21 строка) метрики на тесте очень шумные — это нормально для учебного
примера. Смысл шага — показать, как модель обучается на данных из DDS и сохраняет прогнозы в ДМ.

### Ячейка 4. Считаем прогнозы по всем строкам DDS

```python
data["predicted_temperature_c"] = model.predict(X).round(3)
data["residual_c"] = (data["temperature_c"] - data["predicted_temperature_c"]).round(3)

data[["city", "observed_at", "temperature_c", "predicted_temperature_c", "residual_c"]].head(10)
```

### Ячейка 5. Записываем ДМ-витрину в Iceberg через Trino

Таблицу называем с суффиксом пользователя, чтобы не пересечься с другими студентами в общем
namespace `dm`. Запросы идемпотентны: перед вставкой удаляем строки своей модели
(`model_name = 'linear_regression_v1'`), а не всю таблицу.

```python
USER = re.sub(r"[^a-z0-9_]", "_", me().lower())
MODEL_NAME = "linear_regression_v1"
DM_TABLE = f"iceberg.dm.{USER}_weather_ml_predictions"

def _sql_str(value) -> str:
    return str(value).replace("'", "''")

with engine.begin() as conn:
    conn.exec_driver_sql(f"""
        CREATE TABLE IF NOT EXISTS {DM_TABLE} (
            city VARCHAR,
            observed_at TIMESTAMP(6) WITH TIME ZONE,
            actual_temperature_c DOUBLE,
            predicted_temperature_c DOUBLE,
            residual_c DOUBLE,
            model_name VARCHAR,
            scored_at TIMESTAMP(6) WITH TIME ZONE
        )
    """)

    conn.exec_driver_sql(
        f"DELETE FROM {DM_TABLE} WHERE model_name = '{_sql_str(MODEL_NAME)}'"
    )

    values = []
    for row in data.itertuples(index=False):
        ts = pd.Timestamp(row.observed_at).strftime("%Y-%m-%d %H:%M:%S")
        values.append(
            "("
            f"'{_sql_str(row.city)}', "
            f"TIMESTAMP '{ts} UTC', "
            f"{float(row.temperature_c):.4f}, "
            f"{float(row.predicted_temperature_c):.4f}, "
            f"{float(row.residual_c):.4f}, "
            f"'{_sql_str(MODEL_NAME)}', "
            "CURRENT_TIMESTAMP"
            ")"
        )

    conn.exec_driver_sql(f"""
        INSERT INTO {DM_TABLE} (
            city, observed_at, actual_temperature_c, predicted_temperature_c,
            residual_c, model_name, scored_at
        )
        VALUES {", ".join(values)}
    """)

print("Записано в", DM_TABLE, "строк:", len(values))
```

Что здесь важно:

- `CREATE TABLE IF NOT EXISTS` создаёт Iceberg-таблицу в каталоге Trino `iceberg` (Polaris `demo`);
- `DELETE FROM ... WHERE model_name = ...` делает повторный запуск ячейки безопасным: старые прогнозы
  этой модели заменяются новыми, таблица не растёт бесконечно;
- `observed_at` передаём как `TIMESTAMP '... UTC'`, потому что в DDL это `TIMESTAMP(6) WITH TIME ZONE`;
- `scored_at` заполняется `CURRENT_TIMESTAMP` на стороне Trino;
- **не используйте `DROP TABLE ... PURGE`** для очистки: в Trino Iceberg `DROP TABLE` ходит в Polaris
  под сервисным принципалом, которому может быть запрещён `DROP_TABLE_WITH_PURGE`. Если нужно удалить
  таблицу — используйте Polaris Console или попросите администратора; для пересоздания достаточно
  `DELETE`/`CREATE OR REPLACE`.

### Ячейка 6. Читаем ДМ-витрину обратно через Trino и проверяем

```python
dm = pd.read_sql(
    f"SELECT * FROM {DM_TABLE} ORDER BY city, observed_at",
    engine,
)
dm["observed_at"] = pd.to_datetime(dm["observed_at"], utc=True)
dm.head(10)
```

Сводка по городам:

```python
summary = (
    dm.assign(abs_residual=dm["residual_c"].abs())
    .groupby("city", as_index=False)
    .agg(
        rows=("city", "size"),
        mae_c=("abs_residual", "mean"),
        max_abs_err_c=("abs_residual", "max"),
    )
)
summary["mae_c"] = summary["mae_c"].round(3)
summary["max_abs_err_c"] = summary["max_abs_err_c"].round(3)
summary
```

### Ячейка 7. Визуализация: факт vs прогноз по городам

```python
dm_long = dm.melt(
    id_vars=["city", "observed_at"],
    value_vars=["actual_temperature_c", "predicted_temperature_c"],
    var_name="series",
    value_name="temperature_c",
)

chart = (
    alt.Chart(dm_long)
    .mark_line(point=True)
    .encode(
        x=alt.X("observed_at:T", title="Время наблюдения (UTC)"),
        y=alt.Y("temperature_c:Q", title="Температура, °C"),
        color=alt.Color("city:N", title="Город"),
        strokeDash=alt.StrokeDash("series:N", title="Ряд"),
        tooltip=[
            alt.Tooltip("city:N", title="Город"),
            alt.Tooltip("observed_at:T", title="Время"),
            alt.Tooltip("series:N", title="Ряд"),
            alt.Tooltip("temperature_c:Q", title="°C", format=".2f"),
        ],
    )
    .properties(title="DDS → ML → DM: факт и прогноз температуры", width=760, height=360)
)

chart
```

Ошибка по городам:

```python
error_chart = (
    alt.Chart(summary)
    .mark_bar(color="#F58518")
    .encode(
        x=alt.X("city:N", title="Город"),
        y=alt.Y("mae_c:Q", title="MAE, °C"),
        tooltip=[
            alt.Tooltip("city:N", title="Город"),
            alt.Tooltip("mae_c:Q", title="MAE, °C", format=".3f"),
            alt.Tooltip("max_abs_err_c:Q", title="Макс. |ошибка|, °C", format=".3f"),
        ],
    )
    .properties(title="Средняя абсолютная ошибка модели по городам", width=420, height=280)
)

error_chart
```

Если Altair недоступен, тот же график можно построить через matplotlib:

```python
import matplotlib.pyplot as plt

for city, part in dm.groupby("city"):
    part = part.sort_values("observed_at")
    plt.plot(part["observed_at"], part["actual_temperature_c"], marker="o", label=f"{city} факт")
    plt.plot(part["observed_at"], part["predicted_temperature_c"], marker="x", linestyle="--", label=f"{city} прогноз")
plt.title("Факт vs прогноз температуры")
plt.xlabel("Время (UTC)")
plt.ylabel("°C")
plt.legend()
plt.grid(True)
plt.show()
```

### Ячейка 8 (опционально). SQL-проверка витрины в Trino UI

Откройте https://trino-demo.okdp.83.166.237.128.nip.io/ и выполните (заменив `<ваш_логин>`):

```sql
SHOW TABLES FROM iceberg.dm;

SELECT city, count(*) AS rows, round(avg(abs(residual_c)), 3) AS mae_c
FROM iceberg.dm.<ваш_логин>_weather_ml_predictions
GROUP BY city
ORDER BY city;
```

---

## 3. Что получилось

- **Источник:** DDS-витрина `iceberg.dds.weather_observations` (данные пайплайна `raw → dds → ods → dm`).
- **Модель:** `LinearRegression` из `scikit-learn`, обученная в ноутбуке JupyterHub.
- **ДМ-витрина:** Iceberg-таблица `iceberg.dm.<ваш_логин>_weather_ml_predictions` с полями
  `city`, `observed_at`, `actual_temperature_c`, `predicted_temperature_c`, `residual_c`,
  `model_name`, `scored_at`.
- **Визуализация:** линии «факт vs прогноз» по городам и столбцы MAE по городам.
- **Идемпотентность:** повторный запуск ячейки записи не дублирует строки — удаляются только строки
  с тем же `model_name` и вставляются новые.

---

## 4. Частые ошибки и нюансы

| Симптом | Причина / решение |
|---|---|
| `No module named 'sklearn'` | Запущен образ, где нет scikit-learn; выберите профиль PySpark/Data Science или проверьте `import sklearn` (в `all-spark-notebook` и `datascience-notebook` он есть) |
| `trino.exceptions.TrinoUserError` при `SELECT` из `iceberg...` | Нет доступа/токен истёк; перезапустите ядро и выполните ячейку 1 заново; проверьте `access_token()` |
| `Syntax error: Failed to drop table ... PURGE` / `Forbidden: DROP_TABLE_WITH_PURGE` | Не используйте `DROP TABLE` в Trino; для обновления — `DELETE` по `model_name` и `INSERT`, либо `CREATE OR REPLACE TABLE`; удаление таблицы — через Polaris Console/администратора |
| `Table does not exist` | Создайте таблицу ячейкой 5; проверьте полное имя `iceberg.dm.<логин>_weather_ml_predictions` |
| `Table already exists` | В примере `CREATE TABLE IF NOT EXISTS`; если создаёте вручную — используйте `IF NOT EXISTS` или уникальное имя |
| DDS пуста / мало строк | Запустите DAG `weather_15min_pipeline` в Airflow; проверьте `SELECT count(*) FROM iceberg.dds.weather_observations` |
| Метрики модели странные | На 21 строке тестовая выборка крошечная, метрики шумные. Для реального ML нужна история; увеличьте период накопления DDS или добавьте признаки (лаги, час дня и т.п.) |
| `verify: False` | Учебный стенд использует самоподписанный сертификат; в проде нужен нормальный CA и `verify: True` |
| Конфликт таблиц с другими студентами | Имя таблицы содержит `<ваш_логин>`; не используйте общее имя без суффикса |

---

## 5. Связь с другими примерами

- [`jupyterhub-spark-trino-example.md`](./jupyterhub-spark-trino-example.md) — PySpark + Trino:
  чтение bronze, запись Iceberg в `gold` и визуализация.
- [`weather-pipeline-example.md`](./weather-pipeline-example.md) — как наполняются
  `iceberg.dds.weather_observations`, `iceberg.ods.weather_city_current`,
  `iceberg.dm.weather_city_hourly`.
- [`spark-dag-example.md`](./spark-dag-example.md) — запуск Spark-заданий из Airflow.
- [`trino-iceberg.md`](./trino-iceberg.md) — подключение к Trino и работа со схемами в Iceberg.
