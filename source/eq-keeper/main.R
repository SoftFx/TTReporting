#!/usr/bin/env Rscript
# eq-keeper: раз в час пишет срезы equity по счетам MT4 / MT5 / TT в схему eq_keeper (ReportingServer).
# Запуск:  Rscript main.R                 — обычный сбор (пишет в БД)
#          Rscript main.R --dry-run       — без записи: число строк и примеры по каждому серверу
#          Rscript main.R --only=mt5_live,tts_ttlive   — только перечисленные серверы
#          Rscript main.R --verbose       — дополнительно печатает весь конфиг (пароли скрыты)
# Лог одного запуска (stdout, его показывает Cronicle): шапка (конфиг коротко), по строке на сервер,
# строка deposits при движениях денег, в конце одна строка RESULT. Полный журнал — eq_keeper.load_log.

suppressPackageStartupMessages({
  library(yaml)
  library(jsonlite)
})
`%||%` <- function(a, b) if (is.null(a)) b else a
source('../common/helpFunctions.R') #load_config: read YAML + substitute ${VAR} from .env / env
source('task_EQ_Keeper.R')
cfg_path   <- "./configDocker/config.yaml"  # read-only bind mount
state_path <- "./dataDocker/state.json"     # read-write bind mount
########################################################################

args    <- commandArgs(trailingOnly = TRUE)
dry_run <- "--dry-run" %in% args
verbose <- "--verbose" %in% args
only    <- sub("^--only=", "", grep("^--only=", args, value = TRUE))
only    <- if (length(only)) trimws(unlist(strsplit(only, ","))) else NULL

to_iso_utc <- function(x) strftime(x, "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")

t_start <- Sys.time()

if (!file.exists(cfg_path)) stop("Config not found at: ", cfg_path)
cfg <- load_config(cfg_path)
if (verbose) cat("=== CONFIG ===\n", toJSON(redact_secrets(cfg), auto_unbox = TRUE, pretty = TRUE), "\n", sep = "")

res <- execute_task_eq_keeper(config = cfg, dry_run = dry_run, only = only)

t_end <- Sys.time()
run_count <- NA
if (!dry_run) {
  prev <- if (file.exists(state_path)) tryCatch(read_json(state_path, simplifyVector = TRUE), error = function(e) list()) else list()
  state <- list(
    started_at   = to_iso_utc(t_start),
    executed_at  = to_iso_utc(t_end),
    duration_sec = as.numeric(difftime(t_end, t_start, units = "secs")),
    run_time_utc = to_iso_utc(res$run_time),
    ok           = res$ok,
    run_count    = as.integer((prev$run_count %||% 0) + 1L)
  )
  dir.create(dirname(state_path), showWarnings = FALSE, recursive = TRUE)
  write_json(state, state_path, auto_unbox = TRUE, pretty = TRUE)
  run_count <- state$run_count
}
n_srv <- nrow(res$summary)
cat(sprintf("RESULT %s %d/%d | rows_data %d | %.1fs | %s%s%s\n",
            if (res$ok) "OK" else "ERROR", n_srv - length(res$failed), n_srv,
            as.integer(sum(res$summary$rows_data, na.rm = TRUE)),
            as.numeric(difftime(t_end, t_start, units = "secs")), res$hsm,
            if (length(res$failed)) paste0(" | failed: ", paste(res$failed, collapse = ", ")) else "",
            if (is.na(run_count)) "" else paste0(" | run_count ", run_count)))

# Ненулевой код выхода, если хотя бы один сервер упал — Cronicle покажет задачу красной
if (!res$ok) quit(status = 1)
