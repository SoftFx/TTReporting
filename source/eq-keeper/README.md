# eq-keeper

Раз в час пишет срезы equity по счетам MT4 / MT5 / TT в схему `eq_keeper` базы ReportingServer
(PostgreSQL, роль `user_eq_keeper`). Заменяет старый `RTools/RScripts/EQ/equityKeeper2.R`.
Таблицы создаются скриптом `create_eq_keeper_tables.sql` (лежит вне репо, в `My_DataSources&AI/PostgreSQL`;
DDL запускается вручную в DBeaver от `user_eq_keeper`).

## Как запускать

```bash
Rscript main.R                              # обычный сбор (пишет в БД и в HSM)
Rscript main.R --dry-run                    # без записи: строка по каждому серверу + примеры строк
Rscript main.R --only=mt5_live,tts_ttlive   # только перечисленные серверы
Rscript main.R --verbose                    # дополнительно печатает весь конфиг (пароли = ***)
```

Локально: `localTest.bat` / `localDryRun.bat`. Пароли — в `source/eq-keeper/.env` (не в git):
`MT4_PASSWORD`, `MT5_PASSWORD`, `EQ_KEEPER_PG_PASSWORD`, `HSM_PRODUCT_KEY`.
В Docker те же переменные приходят из блока `environment:` в compose.

Код выхода 1, если хоть один сервер не собрался (Cronicle покажет запуск красным).

## Источники и фильтры (`configDocker/config.yaml`)

| Сервер | Откуда | Фильтр |
|---|---|---|
| `mt4_ecn` | MySQL-реплика `mt4_ecn` | группы `*3*`, `*4*`, `*9*` |
| `mt4_bots_ecn` | MySQL-реплика `mt4_bots_ecn` | все группы |
| `mt5_live` | MySQL-реплика `mt5` | группы `real*` |
| `tts_ttlive` | схема `tts_ttlive` в ReportingServer | без домена Default, без 100087, 100106 |
| `tts_ttlive_eu` | схема `tts_ttlive_eu` | без 100086 |
| `tts_prometheus` | схема `tts_prometheus` | без домена Default |

Фильтры в конфиге: `include_groups` / `exclude_groups` (шаблоны со `*`), `include_domains` /
`exclude_domains` (TT), `exclude_logins`. Каждый сервер — отдельный шаг: сбой одного не останавливает остальные.

## Таблицы

- **`storage_data_mt4 / _mt5 / _tt`** — одна строка = счёт в одном запуске:
  `run_time_utc`, `snapshot_time_utc`, `snapshot_time_server`, `server`, `login`, `user_coef`,
  `equity`, `margin`, `balance`, `net_deposit`, `max_deposit_growth`, `net_deposit_total`.
  Пишутся счета с ненулевыми данными + один раз счёт, ставший нулевым (`skip_zero_accounts: true`).
- **`storage_acc_mt4 / _mt5 / _tt`** — все счета источника после фильтров, с накоплением.
  `first_seen_utc` / `last_seen_utc` — когда счёт впервые / последний раз был в источнике
  (в MT нет архива: удалённый счёт перестаёт обновлять `last_seen_utc`); `last_data_utc` — последний срез со строкой данных.
- **`load_log`** — одна строка = сервер в запуске: статус, число строк, момент среза, текст ошибки.

Все записи — идемпотентные upsert-ы по первичному ключу.

## Время и депозиты

- `run_time_utc` — момент запуска (одинаковый у всех серверов запуска).
- `snapshot_time_utc` — реальный момент среза: MT — момент чтения; TT — последняя запись `Equities`
  (пишется раз в ~5 мин, берётся не старше `tt_equity_lookback_minutes`).
  `snapshot_time_server` — то же по часам сервера (MT = UTC + `mt5_time.TimeZone`, TT = UTC).
- Балансовые операции (balance + credit, без фильтра по комментариям, т.е. включая Daily Fee и Dividend):
  MT4 `mt4_trades` CMD 6,7; MT5 `mt5_deals` Action 2,3; TT `TradeReports` TrType 5,6.
- `net_deposit` — сумма операций в интервале (прошлый срез счёта; текущий срез].
  `max_deposit_growth` = max(cumsum(c(0, операции))). `net_deposit_total` — вся история по текущий срез включительно,
  поэтому `net_deposit_total(t) − net_deposit_total(t−1) = net_deposit(t)`.

## HSM

`monitoring.connection.paths`:
1. `EQ_Keeper_AP` — после каждого запуска: `true` / Ok (все серверы собраны) или `false` / Error
   с комментарием `Error: <сервер> Unable to connect, ...`;
2. `TasksErrors_AP` — общий сенсор ошибок, только при ошибках.

`--dry-run` в HSM не пишет.

## Лог одного запуска (stdout → Cronicle)

```
=== EQ_Keeper run_time_utc 2026-12-17 10:01:03 ===
config: target ReportingServer@... | skip_zero_accounts=TRUE | tt_equity_lookback=30m | MT time zone UTC+120m
servers: mt4_ecn[*3*,*4*,*9*]  mt4_bots_ecn[all]  mt5_live[real*]  tts_ttlive[-Default -100087 -100106] ...
mt4_ecn         ok     16.6s  snap 10:01:04 (srv 12:01:04)  prev 09:01  data   307  acc   5863  excl  1202  zero   5556  dep 1 / 6 467.50
                deposits: 1528462 +6467.50
tts_ttlive      ok      7.4s  snap 10:00:00 (srv 10:00:00)  prev 09:00  data   198  acc  77534  excl   103  zero  23204  dep 1 / 1.00  eq_older 0  bal_diff 0
...
RESULT OK 6/6 | rows_data 715 | 29.9s | HSM EQ_Keeper_AP=TRUE | run_count 20
```

Колонки строки сервера: длительность шага; `snap` — момент среза (UTC и по часам сервера); `prev` — прошлый срез;
`data` / `acc` — строк записано в storage_data / storage_acc; `excl` — отсеяно фильтрами; `zero` — нулевых счетов
(не пишутся); `dep N / сумма` — счета с балансовыми операциями в интервале; TT: `eq_older` — счета со срезом
`Equities` старше общего, `bal_diff` — баланс из TradeReports отличается от `Accounts.Balance`.
При ошибке строка сервера — `ERROR` и текст ошибки, в `RESULT` — `failed: <серверы>`.

`dataDocker/state.json` — время последнего запуска и `run_count`.

## Деплой (Docker / Cronicle)

- Образ: `build/eq-keeper` → `softfx/tt-reporting:latest-eq-keeper` (GitHub Actions `release-dockerhub`, вариант `eq-keeper`).
- Сервис `eq-keeper` в `prod/docker-compose.yml`; на сервере `/opt/automation/jobs/eq-keeper/configDocker/config.yaml`
  (копируется вручную, в git его нет) и `/opt/automation/jobs/eq-keeper/dataDocker/`.
- В серверном `/opt/automation/jobs/.env` нужна `EQ_KEEPER_PG_PASSWORD` (остальные переменные общие).
- Cronicle: каждый час в :01, `docker compose run --rm eq-keeper`.
- До переезда на сервер таска запускалась локально (Windows Task Scheduler `EQ_Keeper_hourly`, лог
  `dataDocker/local_hourly.log`) — при запуске на сервере её надо отключить, иначе будут двойные срезы.
