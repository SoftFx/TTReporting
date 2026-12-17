# user_coef — коэффициент вывода средств на LP: MT4 mt4_users.ID, MT5 mt5_users.ID, TT Accounts.InternalComment.
# eq-keeper: запросы к источникам (MT4 / MT5 MySQL-реплики, TT схемы tts_* в ReportingServer),
# расчёт балансовых операций и запись в схему eq_keeper.
#
# Все времена внутри R — POSIXct в UTC. MT-базы хранят время по часам MT-сервера
# (UTC + mt5_time.TimeZone): граница запроса сдвигается на tz_min, а полученное время переводится в UTC.
# В eq_keeper колонки *_utc / *_server — тип timestamp (без пояса), пишутся текстом 'YYYY-mm-dd HH:MM:SS'.
#
# Момент среза (snapshot_time_utc): MT — момент чтения сервера; TT — последняя запись Equities по счёту
# не позже run_time_utc. equity / margin / balance — на этот момент. net_deposit — операции в интервале
# (snapshot_time_utc прошлой строки счёта; snapshot_time_utc этой строки].

`%||%` <- function(a, b) if (is.null(a)) b else a

fmt_ts <- function(x) format(x, "%Y-%m-%d %H:%M:%S", tz = "UTC")
now_sec <- function() as.POSIXct(floor(as.numeric(Sys.time())), origin = "1970-01-01", tz = "UTC")  # без долей секунды
sql_ts <- function(x) paste0("'", fmt_ts(x), "'")

# ---------------------------------------------------------------------------
# Подключения
# ---------------------------------------------------------------------------
connect_mt <- function(c) {
  dbConnect(RMariaDB::MariaDB(), dbname = c$dbname, user = c$user, password = c$password,
            host = c$host, port = as.integer(c$port %||% 3306), bigint = "numeric")
}

connect_pg <- function(c) {
  con <- dbConnect(RPostgres::Postgres(), dbname = c$postgre_DB, user = c$postgre_USER,
                   password = c$postgre_PASSWORD, host = c$postgre_HOST,
                   port = as.integer(c$postgre_PORT %||% 5432), bigint = "numeric")
  dbExecute(con, "SET TIME ZONE 'UTC'")
  con
}

q_dt <- function(con, sql) as.data.table(dbGetQuery(con, sql))

# ---------------------------------------------------------------------------
# Фильтры счетов (по каждому серверу из config.yaml)
#   include_groups / exclude_groups — шаблоны со *, без учёта регистра
#   include_domains / exclude_domains — только TT, точное имя домена
#   exclude_logins — номера счетов
# Возвращает list(acc = оставшиеся, excluded = сколько отброшено фильтрами)
# ---------------------------------------------------------------------------
match_any <- function(x, patterns) {
  if (!length(patterns)) return(rep(FALSE, length(x)))
  rx <- paste0("(", paste(vapply(patterns, utils::glob2rx, ""), collapse = ")|("), ")")
  grepl(rx, x, ignore.case = TRUE, perl = TRUE)
}

apply_filters <- function(acc, f) {
  n0 <- nrow(acc)
  keep <- rep(TRUE, n0)
  g <- fifelse(is.na(acc$group_name), "", acc$group_name)
  if (length(f$include_groups))  keep <- keep & match_any(g, unlist(f$include_groups))
  if (length(f$exclude_groups))  keep <- keep & !match_any(g, unlist(f$exclude_groups))
  if ("domain" %in% names(acc)) {
    if (length(f$include_domains)) keep <- keep & acc$domain %in% unlist(f$include_domains)
    if (length(f$exclude_domains)) keep <- keep & !(acc$domain %in% unlist(f$exclude_domains))
  }
  if (length(f$exclude_logins))  keep <- keep & !(acc$login %in% as.numeric(unlist(f$exclude_logins)))
  list(acc = acc[keep], excluded = n0 - sum(keep))
}

# ---------------------------------------------------------------------------
# Балансовые операции -> net_deposit, max_deposit_growth, net_deposit_total
#   ops:    login, op_time (UTC), ticket, amount — все операции до run_time (одна выборка: в mt5_deals и
#           TradeReports нет индекса по времени/типу, каждый запрос — полное чтение таблицы)
#   bounds: login, start_utc, end_utc — интервал каждого счёта (start_utc; end_utc], end_utc = момент среза.
#           start_utc = NA -> интервал пустой (самый первый сбор).
#   net_deposit_total — все операции счёта по end_utc включительно.
# ---------------------------------------------------------------------------
calc_deposits <- function(ops, bounds) {
  o <- ops[bounds, on = "login", nomatch = 0L][op_time <= end_utc]
  totals <- o[, .(net_deposit_total = sum(amount)), by = login]
  win <- o[!is.na(start_utc) & op_time > start_utc]
  if (nrow(win)) {
    setorder(win, login, op_time, ticket)
    agg <- win[, .(net_deposit = sum(amount), max_deposit_growth = max(cumsum(c(0, amount))),
                   n_ops = .N), by = login]
  } else {
    agg <- data.table(login = numeric(), net_deposit = numeric(), max_deposit_growth = numeric(),
                      n_ops = integer())
  }
  merge(agg, totals, by = "login", all = TRUE)
}

join_deposits <- function(acc, dep) {
  res <- merge(acc, dep, by = "login", all.x = TRUE)
  for (col in c("net_deposit", "max_deposit_growth", "net_deposit_total"))
    set(res, which(is.na(res[[col]])), col, 0)
  res[is.na(n_ops), n_ops := 0L]
  res
}

# ---------------------------------------------------------------------------
# MT: часовой пояс сервера (минуты от UTC) из mt5_time
# ---------------------------------------------------------------------------
get_mt5_timezone <- function(c) {
  con <- connect_mt(c); on.exit(dbDisconnect(con))
  tz <- q_dt(con, "SELECT TimeZone FROM mt5_time LIMIT 1")
  if (!nrow(tz)) stop("mt5_time is empty")
  as.integer(tz$TimeZone[1])
}

# ---------------------------------------------------------------------------
# MT4 (только хеджинговая модель -> account_type = Gross)
# Срез = момент перед чтением mt4_users; операции — по этот момент (по часам сервера).
# ---------------------------------------------------------------------------
collect_mt4 <- function(c, tz_min) {
  con <- connect_mt(c); on.exit(dbDisconnect(con))
  shift <- tz_min * 60
  snap <- now_sec()
  acc <- q_dt(con, "SELECT LOGIN AS login, `GROUP` AS group_name, NAME AS name, CURRENCY AS currency,
                           ID AS user_coef, REGDATE AS registered_utc,
                           EQUITY AS equity, MARGIN AS margin, BALANCE AS balance
                    FROM mt4_users")
  ops <- q_dt(con, sprintf("SELECT LOGIN AS login, OPEN_TIME AS op_time, TICKET AS ticket, PROFIT AS amount
                            FROM mt4_trades WHERE CMD IN (6,7) AND OPEN_TIME <= %s", sql_ts(snap + shift)))
  acc[, `:=`(registered_utc = registered_utc - shift, domain = NA_character_, account_type = "Gross",
             is_archived = NA, snapshot_time_utc = snap)]
  ops[, op_time := op_time - shift]
  list(acc = acc, ops = ops, snapshot_utc = snap, accounts = acc[, .(login, group_name, name, currency, user_coef, registered_utc, domain, account_type, is_archived)])
}

# ---------------------------------------------------------------------------
# MT5 (Net / Gross — по группе: mt5_groups.MarginMode 0 Net, 1 Exchange, 2 Gross)
# ---------------------------------------------------------------------------
collect_mt5 <- function(c, tz_min) {
  con <- connect_mt(c); on.exit(dbDisconnect(con))
  shift <- tz_min * 60
  snap <- now_sec()
  acc <- q_dt(con, "SELECT u.Login AS login, u.`Group` AS group_name, u.Name AS name, g.Currency AS currency,
                           u.ID AS user_coef, u.Registration AS registered_utc,
                           CASE g.MarginMode WHEN 0 THEN 'Net' WHEN 1 THEN 'Exchange' WHEN 2 THEN 'Gross' END AS account_type,
                           a.Equity AS equity, a.Margin AS margin, a.Balance AS balance
                    FROM mt5_users u
                    JOIN mt5_accounts a ON a.Login = u.Login
                    LEFT JOIN mt5_groups g ON g.`Group` = u.`Group`")
  ops <- q_dt(con, sprintf("SELECT Login AS login, Time AS op_time, Deal AS ticket, Profit AS amount
                            FROM mt5_deals WHERE Action IN (2,3) AND Time <= %s", sql_ts(snap + shift)))
  acc[, `:=`(registered_utc = registered_utc - shift, domain = NA_character_, is_archived = NA,
             snapshot_time_utc = snap)]
  ops[, op_time := op_time - shift]
  list(acc = acc, ops = ops, snapshot_utc = snap, accounts = acc[, .(login, group_name, name, currency, user_coef, registered_utc, domain, account_type, is_archived)])
}

# ---------------------------------------------------------------------------
# TT (схема tts_* в ReportingServer; con — подключение к ReportingServer)
# Данные = счета, у которых есть запись Equities за lookback_min минут до run_time (Equities пишется каждые ~5 мин).
# Список счетов (accounts) = весь Accounts, вместе с архивными.
# Срез счёта = время этой записи; equity / margin — из неё.
# balance на срез = последний TradeReports.Balance не позже среза (порядок TrTime, Created).
#   Accounts.Balance напрямую не берём: у активно торгующих счетов он бывает временно неверным
#   (22702989, 2026-12-16: Accounts.Balance 1 058 894 при TradeReports.Balance и Equities 184 675).
#   Индекс в TradeReports только по AccountFk (без времени), поэтому «последний отчёт до среза» по счёту
#   читает все его отчёты — у активных счетов десятки тысяч. Вместо этого одна выборка TradeReports:
#     балансовые операции (TrType 5,6) до run_time  +  все отчёты за recent_h часов до самого раннего среза.
#   По счёту: есть отчёты в (срез − recent_h; срез] -> Balance последнего из них;
#             нет, и после среза тоже нет -> Accounts.Balance (счёт не активен, значение устоялось);
#             нет, но после среза есть -> отдельный запрос по индексу AccountFk (редкий случай).
# ---------------------------------------------------------------------------
collect_tt <- function(con, schema, run_utc, lookback_min, recent_h = 24) {
  s <- DBI::dbQuoteIdentifier(con, schema)
  acc <- q_dt(con, sprintf('
    WITH eq AS (
      SELECT DISTINCT ON ("AccountFk") "AccountFk", "Timestamp", "Equity", "Margin"
      FROM %1$s."Equities"
      WHERE "Timestamp" > %2$s::timestamptz - interval \'%3$d minutes\' AND "Timestamp" <= %2$s::timestamptz
      ORDER BY "AccountFk", "Timestamp" DESC)
    SELECT a."Id" AS login, COALESCE(a."Group", g."Name") AS group_name, a."Name" AS name,
           a."Currency" AS currency, a."InternalComment" AS user_coef, a."RegistrationDate" AS registered_utc,
           d."Name" AS domain,
           CASE a."Type" WHEN 0 THEN \'Gross\' WHEN 1 THEN \'Net\' WHEN 2 THEN \'Cash\' END AS account_type,
           (a."Archived" OR a."Deleted") AS is_archived,
           eq."Equity" AS equity, eq."Margin" AS margin, a."Balance" AS balance_accounts,
           eq."Timestamp" AS snapshot_time_utc
    FROM eq
    JOIN %1$s."Accounts" a ON a."Id" = eq."AccountFk"
    LEFT JOIN %1$s."Groups" g ON g."Id" = a."GroupFk"
    LEFT JOIN %1$s."Domains" d ON d."Id" = g."DomainFk"', s, sql_ts(run_utc), as.integer(lookback_min)))
  if (!nrow(acc)) stop(sprintf("no Equities rows in the last %d minutes before %s", lookback_min, fmt_ts(run_utc)))
  recent_from <- min(acc$snapshot_time_utc) - recent_h * 3600

  tr <- q_dt(con, sprintf('SELECT "AccountFk" AS login, "TrTime" AS op_time, "Created" AS created, "Id" AS ticket,
                                  "TrType" AS tr_type, "BalanceMovement" AS amount, "Balance" AS bal
                           FROM %s."TradeReports"
                           WHERE ("TrType" IN (5,6) AND "TrTime" <= %s) OR "TrTime" > %s',
                          s, sql_ts(run_utc), sql_ts(recent_from)))

  # --- balance на срез
  acc[, balance := as.numeric(balance_accounts)]
  rec <- tr[!is.na(bal)][acc[, .(login, snap = snapshot_time_utc)], on = "login", nomatch = 0L]
  before <- rec[op_time <= snap & op_time > snap - recent_h * 3600][order(login, op_time, created)][, .(bal = last(bal)), by = login]
  acc[before, balance := as.numeric(i.bal), on = "login"]
  need <- setdiff(unique(rec[op_time > snap, login]), before$login)
  if (length(need)) {
    v <- acc[login %in% need, sprintf("(%.0f, %s::timestamptz)", login, sql_ts(snapshot_time_utc))]
    far <- q_dt(con, sprintf('SELECT v.login, (SELECT t."Balance" FROM %s."TradeReports" t
                                               WHERE t."AccountFk" = v.login AND t."TrTime" <= v.snap AND t."Balance" IS NOT NULL
                                               ORDER BY t."TrTime" DESC, t."Created" DESC LIMIT 1) AS bal
                              FROM (VALUES %s) AS v(login, snap)', s, paste(v, collapse = ",")))
    far[is.na(bal), bal := 0]                                       # отчётов до среза нет -> баланс 0
    acc[far, balance := as.numeric(i.bal), on = "login"]
  }
  n_bal_diff <- acc[abs(balance - fcoalesce(as.numeric(balance_accounts), 0)) > 0.005, .N]
  acc[, balance_accounts := NULL]

  # --- балансовые операции; порядок операций с одинаковым TrTime — по Created
  ops <- tr[tr_type %in% c(5L, 6L) & op_time <= run_utc,
            .(login, op_time, ticket = as.numeric(created), amount = fcoalesce(as.numeric(amount), 0))]
  accounts <- q_dt(con, sprintf('
    SELECT a."Id" AS login, COALESCE(a."Group", g."Name") AS group_name, a."Name" AS name,
           a."Currency" AS currency, a."InternalComment" AS user_coef, a."RegistrationDate" AS registered_utc,
           d."Name" AS domain,
           CASE a."Type" WHEN 0 THEN \'Gross\' WHEN 1 THEN \'Net\' WHEN 2 THEN \'Cash\' END AS account_type,
           (a."Archived" OR a."Deleted") AS is_archived
    FROM %1$s."Accounts" a
    LEFT JOIN %1$s."Groups" g ON g."Id" = a."GroupFk"
    LEFT JOIN %1$s."Domains" d ON d."Id" = g."DomainFk"', s))
  list(acc = acc, ops = ops, snapshot_utc = max(acc$snapshot_time_utc), balance_differs = n_bal_diff,
       balance_far = length(need), accounts = accounts)
}

# ---------------------------------------------------------------------------
# eq_keeper: прошлые срезы, журнал, запись
# ---------------------------------------------------------------------------

# Прошлый успешный запуск этого сервера (раньше текущего): run_time_utc и snapshot_time_utc; NULL — не было
get_prev_run <- function(con, server, run_utc) {
  r <- dbGetQuery(con, "SELECT run_time_utc, snapshot_time_utc FROM eq_keeper.load_log
                        WHERE server = $1 AND status = 'ok' AND run_time_utc < $2::timestamp
                        ORDER BY run_time_utc DESC LIMIT 1", params = list(server, fmt_ts(run_utc)))
  if (!nrow(r)) NULL else list(run = as.POSIXct(r$run_time_utc[1], tz = "UTC"),
                               snap = as.POSIXct(r$snapshot_time_utc[1], tz = "UTC"))
}

# Срез последней строки данных каждого счёта сервера (storage_acc.last_data_utc) — начало интервала net_deposit
get_last_data <- function(con, platform, server) {
  r <- as.data.table(dbGetQuery(con, sprintf("SELECT login, last_data_utc FROM eq_keeper.storage_acc_%s
                                              WHERE server = $1 AND last_data_utc IS NOT NULL",
                                             platform), params = list(server)))
  r[, last_data_utc := as.POSIXct(last_data_utc, tz = "UTC")]
  r
}

# Счета с ненулевой строкой в прошлом запуске — для правила «ненулевые + ставшие 0»
get_prev_nonzero_logins <- function(con, platform, server, prev_run) {
  if (is.null(prev_run)) return(numeric())
  dbGetQuery(con, sprintf("SELECT login FROM eq_keeper.storage_data_%s
                           WHERE server = $1 AND run_time_utc = $2::timestamp
                             AND (equity <> 0 OR balance <> 0 OR margin <> 0
                                  OR net_deposit <> 0 OR max_deposit_growth <> 0)", platform),
             params = list(server, fmt_ts(prev_run)))$login
}

log_start <- function(con, platform, server, run_utc, started_utc) {
  dbGetQuery(con, "INSERT INTO eq_keeper.load_log (platform, server, run_time_utc, started_at_utc, status)
                   VALUES ($1, $2, $3::timestamp, $4::timestamp, 'running') RETURNING id",
             params = list(platform, server, fmt_ts(run_utc), fmt_ts(started_utc)))$id[1]
}

log_finish <- function(con, id, status, snap_utc = NA, snap_server = NA, rows_data = NA, rows_acc = NA,
                       rows_excluded = NA, error_text = NA) {
  ts_or_na <- function(x) if (length(x) == 1 && is.na(x)) NA_character_ else fmt_ts(x)
  dbExecute(con, "UPDATE eq_keeper.load_log
                  SET finished_at_utc = (now() AT TIME ZONE 'UTC'), status = $2,
                      snapshot_time_utc = $3::timestamp, snapshot_time_server = $4::timestamp,
                      rows_data = $5, rows_acc = $6, rows_excluded = $7, error_text = $8
                  WHERE id = $1",
            params = list(id, status, ts_or_na(snap_utc), ts_or_na(snap_server), as.integer(rows_data),
                          as.integer(rows_acc), as.integer(rows_excluded), substr(as.character(error_text), 1, 2000)))
}

# Запись одного сервера одной транзакцией: storage_data_<platform> + storage_acc_<platform>
# Колонки у всех платформ одинаковые. acc — ВСЕ счета источника после фильтров (накопление):
#   first_seen_utc — только для нового счёта; last_seen_utc — срез этого запуска;
#   last_data_utc  — срез строки данных, если она есть в этом запуске, иначе прежнее значение (GREATEST пропускает NULL).
write_server <- function(con, platform, data, acc) {
  d <- copy(data)
  for (col in c("run_time_utc", "snapshot_time_utc", "snapshot_time_server")) set(d, j = col, value = fmt_ts(d[[col]]))
  a <- copy(acc)
  for (col in c("registered_utc", "first_seen_utc", "last_seen_utc", "last_data_utc")) set(a, j = col, value = fmt_ts(a[[col]]))

  dbBegin(con)
  ok <- FALSE
  on.exit(if (!ok) try(dbRollback(con), silent = TRUE))

  dbWriteTable(con, "eqk_tmp_data", as.data.frame(d), temporary = TRUE, overwrite = TRUE)
  dbExecute(con, sprintf('
    INSERT INTO eq_keeper.storage_data_%s
      (run_time_utc, snapshot_time_utc, snapshot_time_server, server, login, user_coef,
       equity, margin, balance, net_deposit, max_deposit_growth, net_deposit_total)
    SELECT run_time_utc::timestamp, snapshot_time_utc::timestamp, snapshot_time_server::timestamp, server, login::bigint, user_coef,
           equity::numeric, margin::numeric, balance::numeric,
           net_deposit::numeric, max_deposit_growth::numeric, net_deposit_total::numeric
    FROM eqk_tmp_data
    ON CONFLICT (server, login, run_time_utc) DO UPDATE SET
      snapshot_time_utc = EXCLUDED.snapshot_time_utc, snapshot_time_server = EXCLUDED.snapshot_time_server,
      user_coef = EXCLUDED.user_coef, equity = EXCLUDED.equity, margin = EXCLUDED.margin, balance = EXCLUDED.balance,
      net_deposit = EXCLUDED.net_deposit, max_deposit_growth = EXCLUDED.max_deposit_growth,
      net_deposit_total = EXCLUDED.net_deposit_total', platform))

  dbWriteTable(con, "eqk_tmp_acc", as.data.frame(a), temporary = TRUE, overwrite = TRUE)
  dbExecute(con, sprintf('
    INSERT INTO eq_keeper.storage_acc_%s AS t
      (server, login, group_name, name, currency, user_coef, registered_utc, domain, account_type, is_archived,
       first_seen_utc, last_seen_utc, last_data_utc)
    SELECT server, login::bigint, group_name, name, currency, user_coef, registered_utc::timestamp,
           domain, account_type, is_archived, first_seen_utc::timestamp, last_seen_utc::timestamp, last_data_utc::timestamp
    FROM eqk_tmp_acc
    ON CONFLICT (server, login) DO UPDATE SET
      group_name = EXCLUDED.group_name, name = EXCLUDED.name, currency = EXCLUDED.currency,
      user_coef = EXCLUDED.user_coef, registered_utc = EXCLUDED.registered_utc, domain = EXCLUDED.domain,
      account_type = EXCLUDED.account_type, is_archived = EXCLUDED.is_archived,
      last_seen_utc = GREATEST(t.last_seen_utc, EXCLUDED.last_seen_utc),
      last_data_utc = GREATEST(t.last_data_utc, EXCLUDED.last_data_utc)', platform))

  dbExecute(con, "DROP TABLE IF EXISTS eqk_tmp_data")
  dbExecute(con, "DROP TABLE IF EXISTS eqk_tmp_acc")
  dbCommit(con)
  ok <- TRUE
  invisible(TRUE)
}
