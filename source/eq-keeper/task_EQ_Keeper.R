suppressPackageStartupMessages({  # без «Attaching package: lubridate ... masked» в каждом логе
  library(RMariaDB)
  library(RPostgres)
  library(data.table)
  library(lubridate)
})
source('../common/RMonitoringClient.R') #send data to HSM
source('Functions.R')                    #queries, deposits, write to eq_keeper
options(warn = 1)
options(digits = 10)
options(scipen = 999)
Sys.setenv("TZ" = "UTC")

# Один запуск: срез по всем серверам из config$servers, run_time_utc = момент запуска.
# Каждый сервер — отдельный шаг (tryCatch + строка в eq_keeper.load_log); сбой одного не останавливает остальные.
#   dry_run = TRUE: ничего не пишет (ни в eq_keeper, ни в HSM), печатает число строк и примеры.
#   only    = имена серверов (ключи config$servers$*), чтобы собрать не все.

# HSM. monitoring.connection.paths: [1] EQ_Keeper_AP — после КАЖДОГО запуска: TRUE/Ok или FALSE/Error
#   (коды статуса как у старого EQ: 1 = Ok, 3 = Error) с комментарием «Error: <сервер> Unable to connect, ...»;
#   [2] TasksErrors_AP — общий сенсор ошибок задач, только при ошибках.
hsm_short_error <- function(server, msg) {
  if (grepl("connect|timed? ?out|lost connection|could not|can't|unable|refused|host", msg, ignore.case = TRUE))
    paste(server, "Unable to connect")
  else paste(server, substr(gsub("\\s+", " ", msg), 1, 100))
}
send_hsm <- function(config, hsm_errors) {
  m <- config$monitoring$connection
  if (is.null(m) || !length(m$paths)) return(invisible(FALSE))
  ok <- !length(hsm_errors)
  comment <- if (ok) "" else paste("Error:", paste(hsm_errors, collapse = ", "))
  tryCatch({
    UpdateBoolSensorValue(productKey = m$productKey, address = m$address, port = m$port,
                          path = m$paths[[1]], ok, status = if (ok) 1 else 3, comment = comment)
    if (!ok && length(m$paths) > 1)
      UpdateBoolSensorValue(productKey = m$productKey, address = m$address, port = m$port,
                            path = m$paths[[2]], TRUE, status = 1, comment = paste("EQ_Keeper", comment))
    paste0("HSM ", m$paths[[1]], "=", ok)
  }, error = function(e) paste0("HSM ", m$paths[[1]], " NOT SENT: ", gsub("\\s+", " ", conditionMessage(e))))
}

# Короткое описание фильтров сервера для шапки лога: [*3*,*4*,*9*], [-Default -100087], [all]
filter_txt <- function(f) {
  p <- c(if (length(f$include_groups))  paste(unlist(f$include_groups), collapse = ","),
         if (length(f$exclude_groups))  paste0("-", unlist(f$exclude_groups)),
         if (length(f$include_domains)) paste0("domain:", paste(unlist(f$include_domains), collapse = ",")),
         if (length(f$exclude_domains)) paste0("-", unlist(f$exclude_domains)),
         if (length(f$exclude_logins))  paste0("-", unlist(f$exclude_logins)))
  paste0("[", if (length(p)) paste(p, collapse = " ") else "all", "]")
}

execute_task_eq_keeper <- function(config, dry_run = FALSE, only = NULL, sample_n = 5) {
  st <- config$settings %||% list()
  skip_zero    <- isTRUE(st$skip_zero_accounts)
  lookback_min <- as.integer(st$tt_equity_lookback_minutes %||% 30)

  run_utc <- now_sec()
  cat("=== EQ_Keeper run_time_utc ", fmt_ts(run_utc), if (dry_run) " | DRY RUN (no writes)" else "", " ===\n", sep = "")

  pg <- tryCatch(connect_pg(config$target), error = function(e) {
    cat("RESULT ERROR: cannot connect to ReportingServer:", gsub("\\s+", " ", conditionMessage(e)), "\n")
    if (!dry_run) cat(send_hsm(config, hsm_short_error("ReportingServer (eq_keeper)", conditionMessage(e))), "\n")
    stop(e)
  })
  on.exit(dbDisconnect(pg), add = TRUE)

  # Часовой пояс MT-серверов: из mt5_time первого MT5-сервера, иначе из настроек
  tz_min <- as.integer(st$mt_time_zone_minutes %||% 180)
  if (length(config$servers$mt5)) {
    tz_min <- tryCatch(get_mt5_timezone(config$servers$mt5[[1]]), error = function(e) {
      cat("WARN: cannot read mt5_time, using mt_time_zone_minutes =", tz_min, ":", conditionMessage(e), "\n")
      tz_min
    })
  }
  srv_txt <- unlist(lapply(c("mt4", "mt5", "tt"), function(p)
    vapply(names(config$servers[[p]]), function(s) if (length(only) && !(s %in% only)) NA_character_
           else paste0(s, filter_txt(config$servers[[p]][[s]])), "")))
  cat(sprintf("config: target %s@%s | skip_zero_accounts=%s | tt_equity_lookback=%dm | MT time zone UTC%+dm\n",
              config$target$postgre_DB, config$target$postgre_HOST, skip_zero, lookback_min, tz_min))
  cat("servers:", paste(srv_txt[!is.na(srv_txt)], collapse = "  "), "\n")

  summary <- list()
  errors  <- character()
  hsm_errors <- character()

  for (platform in c("mt4", "mt5", "tt")) {
    for (server in names(config$servers[[platform]])) {
      if (length(only) && !(server %in% only)) next
      c_srv <- config$servers[[platform]][[server]]
      started_utc <- now_sec()
      t0 <- Sys.time()
      log_id <- NA
      res <- tryCatch({
        if (!dry_run) log_id <- log_start(pg, platform, server, run_utc, started_utc)
        prev <- get_prev_run(pg, server, run_utc)

        src <- switch(platform,
          mt4 = collect_mt4(c_srv, tz_min),
          mt5 = collect_mt5(c_srv, tz_min),
          tt  = collect_tt(pg, c_srv$schema %||% server, run_utc, lookback_min))
        snap_utc    <- src$snapshot_utc
        snap_server <- if (platform == "tt") snap_utc else snap_utc + tz_min * 60

        flt <- apply_filters(src$acc, c_srv)
        acc <- flt$acc

        # Интервал каждого счёта: (его прошлый срез; его текущий срез].
        # Нет прошлой строки -> от среза прошлого запуска сервера; самый первый запуск -> пусто.
        last_data <- get_last_data(pg, platform, server)
        bounds <- acc[, .(login, end_utc = snapshot_time_utc)]
        bounds[last_data, start_utc := i.last_data_utc, on = "login"]
        if (!is.null(prev)) bounds[is.na(start_utc), start_utc := prev$snap]
        acc <- join_deposits(acc, calc_deposits(src$ops, bounds))
        acc[, user_coef := as.character(user_coef)]

        tt_extra <- if (platform == "tt")
          sprintf("  eq_older %d  bal_diff %d", sum(acc$snapshot_time_utc < snap_utc), src$balance_differs) else ""

        zero <- acc[, fcoalesce(as.numeric(equity), 0) == 0 & fcoalesce(as.numeric(balance), 0) == 0 &
                      fcoalesce(as.numeric(margin), 0) == 0 & n_ops == 0]
        n_zero <- sum(zero)
        n_became_zero <- 0L
        if (skip_zero) {
          # «ненулевые + ставшие 0»: нулевой счёт пишем, если в прошлом запуске у него была ненулевая строка
          prev_nz <- get_prev_nonzero_logins(pg, platform, server, prev$run)
          became_zero <- zero & acc$login %in% prev_nz
          n_became_zero <- sum(became_zero)
          acc <- acc[!zero | became_zero]
        }

        acc[, `:=`(server = server, run_time_utc = run_utc,
                   snapshot_time_server = snapshot_time_utc + (if (platform == "tt") 0 else tz_min * 60))]
        data <- acc[, .(run_time_utc, snapshot_time_utc, snapshot_time_server, server, login, user_coef,
                        equity, margin, balance, net_deposit, max_deposit_growth, net_deposit_total)]
        # Список счетов: все счета источника после тех же фильтров (накопление; нет в источнике — строка остаётся,
        # last_seen_utc перестаёт обновляться). last_data_utc — только у счетов со строкой данных в этом запуске.
        acc_out <- apply_filters(src$accounts, c_srv)$acc
        acc_out[, `:=`(server = server, user_coef = as.character(user_coef),
                       first_seen_utc = snap_utc, last_seen_utc = snap_utc, last_data_utc = as.POSIXct(NA, tz = "UTC"))]
        acc_out[data, last_data_utc := i.snapshot_time_utc, on = "login"]
        if (any(!data$login %in% acc_out$login)) stop("data rows for accounts missing in the account list")
        acc_out <- acc_out[, .(server, login, group_name, name, currency, user_coef, registered_utc,
                               domain, account_type, is_archived, first_seen_utc, last_seen_utc, last_data_utc)]

        dep <- data[net_deposit != 0 | max_deposit_growth != 0][order(-abs(net_deposit))]

        if (dry_run) {
          cat("-- sample rows (largest equity):\n")
          print(head(data[order(-equity)], sample_n))
        } else {
          write_server(pg, platform, data, acc_out)
          log_finish(pg, log_id, "ok", snap_utc, snap_server, nrow(data), nrow(acc_out), flt$excluded)
        }
        # Одна строка на сервер; при движениях денег — вторая строка со счетами (до 5 самых крупных)
        cat(sprintf("%-15s %-5s %5.1fs  snap %s (srv %s)  prev %s  data %5d  acc %6d  excl %5d  zero %6d%s  dep %d / %s%s\n",
                    server, "ok", as.numeric(difftime(Sys.time(), t0, units = "secs")),
                    format(snap_utc, "%H:%M:%S", tz = "UTC"), format(snap_server, "%H:%M:%S", tz = "UTC"),
                    if (is.null(prev)) "none" else format(prev$snap, "%H:%M", tz = "UTC"),
                    nrow(data), nrow(acc_out), flt$excluded, n_zero,
                    if (n_became_zero) sprintf(" (+%d became 0)", n_became_zero) else "",
                    nrow(dep), formatC(sum(dep$net_deposit), format = "f", digits = 2, big.mark = " "), tt_extra))
        if (nrow(dep))
          cat("                deposits:", paste(sprintf("%d %+.2f", head(dep$login, 5), head(dep$net_deposit, 5)), collapse = ", "),
              if (nrow(dep) > 5) sprintf("... (+%d more)", nrow(dep) - 5) else "", "\n")
        list(platform = platform, server = server, status = "ok", snapshot_utc = fmt_ts(snap_utc),
             rows_data = nrow(data), rows_acc = nrow(acc_out), rows_excluded = flt$excluded, rows_zero = n_zero,
             error = NA_character_)
      }, error = function(e) {
        msg <- conditionMessage(e)
        cat(sprintf("%-15s %-5s %5.1fs  %s\n", server, "ERROR", as.numeric(difftime(Sys.time(), t0, units = "secs")),
                    gsub("\\s+", " ", msg)))
        if (!dry_run && !is.na(log_id)) try(log_finish(pg, log_id, "error", error_text = msg), silent = TRUE)
        list(platform = platform, server = server, status = "error", snapshot_utc = NA_character_,
             rows_data = NA_integer_, rows_acc = NA_integer_, rows_excluded = NA_integer_, rows_zero = NA_integer_,
             error = msg)
      })
      summary[[length(summary) + 1]] <- res
      if (res$status == "error") {
        errors     <- c(errors, paste0(server, ": ", substr(res$error, 1, 150)))
        hsm_errors <- c(hsm_errors, hsm_short_error(server, res$error))
      }
    }
  }

  summary <- rbindlist(summary)

  #### SEND TO HSM — после каждого реального запуска (сухой прогон не шлёт)
  hsm_txt <- if (dry_run) "HSM not sent (dry run)" else send_hsm(config, hsm_errors)

  # Итоговую строку RESULT печатает main.R (там длительность и run_count)
  list(ok = length(errors) == 0, run_time = run_utc, summary = summary, hsm = hsm_txt,
       failed = summary[status == "error", server])
}
