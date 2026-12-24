# Как студенту подключиться к Trino через DBeaver

Trino на стенде требует OAuth-аутентификацию (Keycloak), пароль в JDBC не используется.
DBeaver (Community, встроенный драйвер **Trino** `io.trino.jdbc.TrinoDriver`) умеет это через
свойство JDBC `externalAuthentication=true` — при подключении откроется браузер для входа через SSO.

## Параметры подключения

- Драйвер: **Trino** (Database → New Database Connection → Trino)
- Host: `trino-demo.okdp.83.166.237.128.nip.io`
- Port: `443`
- Database/Catalog: `silver` (или `gold` / `iceberg`; можно пусто)
- Username: ваш студенческий логин (например `abaturov.nikita`)
- Password: **оставить пустым**

### Driver properties (вкладка Driver properties / Свойства драйвера)

| Свойство | Значение | Зачем |
|---|---|---|
| `SSL` | `true` | ingress слушает HTTPS |
| `SSLVerification` | `NONE` | сертификат подписан внутренним «OKDP Sandbox Self-Signed CA», обычной цепочке не доверяет |
| `externalAuthentication` | `true` | вход через браузер (OAuth2 SSO Keycloak) |
| `externalAuthenticationTokenCache` | `SYSTEM` | (опционально) кэшировать токен в `~/.trino`, чтобы не логиниться при каждом подключении |
| `externalAuthenticationRedirectHandlers` | `SYSTEM_OPEN` | (если браузер сам не открывается) на macOS открыть URL командой `open`; можно `PRINT` — URL выведется в консоль/лог DBeaver, открыть вручную |

### Вариант через JDBC URL (вкладка URL вместо Host/Port)

```
jdbc:trino://trino-demo.okdp.83.166.237.128.nip.io:443/silver?SSL=true&SSLVerification=NONE&externalAuthentication=true&externalAuthenticationTokenCache=SYSTEM&user=<логин_студента>
```

## Порядок подключения

1. Создать соединение Trino с параметрами выше → **Test Connection** / **Connect**.
2. Откроется браузер на странице входа Keycloak (через Trino OAuth2-редирект).
3. Войти студенческим логином/паролем → подтвердить доступ.
4. Браузер вернётся на страницу Trino (`/oauth2/callback`) с сообщением об успешной аутентификации →
   DBeaver сам получит токен и завершит подключение.
5. В дереве слева: каталог `silver` → Schemas → ваша схема (`ivanov`) → таблицы.

## Выполнить SQL и создать схему в Iceberg-каталоге

1. В DBeaver открыть **SQL Editor** (New SQL script / `F3` или кнопка SQL).
2. Убедиться, что активное соединение — Trino.
3. Выполнить:

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM silver;

CREATE SCHEMA IF NOT EXISTS silver.ivanov;   -- имя схемы: ваша фамилия/логин, lowercase, [a-z0-9_]

CREATE TABLE silver.ivanov.yellow_sample AS
SELECT * FROM bronze.nyc_tlc.yellow LIMIT 10000;

SHOW TABLES FROM silver.ivanov;
SELECT count(*) FROM silver.ivanov.yellow_sample;
```

После создания обновите дерево: `silver` → Schemas → `ivanov`.

## Частые проблемы

| Симптом | Решение |
|---|---|
| `Connection refused` / timeout | Проверьте Host/Port (`443`) и что включён `SSL=true` |
| `PKIX path building failed` / `unable to find valid certification path` | Не установлен `SSLVerification=NONE` (или импортируйте сертификат «OKDP Sandbox Self-Signed CA» в truststore DBeaver) |
| `401 Unauthorized` / `Invalid credentials` | Включите `externalAuthentication=true`, поля Username = логин, Password пустой; при использовании JWT-токена вручную он не подойдёт (нужен сервисный клиент, у пользовательских токенов нет claim `client_id`) |
| Браузер не открылся | Добавьте `externalAuthenticationRedirectHandlers=SYSTEM_OPEN` (macOS) или `PRINT` и откройте URL из лога DBeaver вручную |
| `Access Denied` / нет прав на схему | Схемы с чужими именами не трогайте; создавайте свои `silver.<фамилия>`; проверьте логин |
| Хотите смотреть несколько каталогов | В Database/Catalog ничего не ставьте и используйте полные имена `<catalog>.<schema>.<table>`; либо создайте отдельные соединения с `silver`, `gold`, `iceberg` |
| Не подключается по OAuth в DBeaver | Запасной вариант: Trino UI https://trino-demo.okdp.83.166.237.128.nip.io/ui/ или Superset SQL Lab (`trino-silver`) |

## Примечания

- В Keycloak у клиента `trino` разрешены redirect URI `https://*`, реальный callback — на координаторе Trino
  (`https://trino-demo.okdp.83.166.237.128.nip.io/oauth2/callback`), поэтому локальный браузерный вход
  из DBeaver не требует ручной настройки redirect-адресов.
- DBeaver-соединение работает с тем же логином, что и веб-интерфейсы; отдельный пароль для Trino не нужен.
- Токен живёт ограниченное время; при истечении DBeaver снова откроет браузер для входа.
