# TTReporting

A collection of scheduled reporting scripts and a web dashboard for TT (Trading Technologies) platform data. Each project is packaged as a self-contained Docker image.

---

## Repository structure

```
TTReporting/
├── source/                  # R source code (one sub-folder per project)
│   ├── common/              # Shared R helpers (PostgresHost.R, RMonitoringClient.R, helpFunctions.R)
│   ├── big-trades/
│   ├── count-trades/
│   ├── diff-prices/
│   ├── big-deposits/
│   ├── negative-equity/
│   ├── tt-statements/       # Account statements (daily / monthly) -> SeaweedFS
│   ├── eq-keeper/           # Hourly equity snapshots MT4/MT5/TT -> ReportingServer schema eq_keeper
│   ├── aggr-data_App/       # Shiny web dashboard
│   └── user-data-App/       # Shiny web dashboard (User Analytics)
│
├── sourcePython/            # Python source code
│   ├── common/              # Shared Python helpers
│   └── swap-updater/        # Python + .NET project — DISABLED, not in use
│
├── build/                   # Dockerfiles (one file per project, no extension)
│   ├── big-trades
│   ├── count-trades
│   ├── diff-prices
│   ├── big-deposits
│   ├── negative-equity
│   ├── tt-statements
│   ├── eq-keeper
│   ├── swap-updater         # DISABLED, not in use
│   ├── aggr-data-app
│   └── user-data-app
│
├── examples/                # Ready-to-use run scripts and docker-compose files
│   ├── docker-compose.yml   # Runs ALL projects from Docker Hub images
│   ├── .env.example         # Template for secrets
│   ├── big-trades/  count-trades/  diff-prices/  big-deposits/  negative-equity/
│   ├── aggr-data/  user-data/
│   ├── swap-updater/        # DISABLED, not in use
│   └── chronicle config/    # Cronicle (scheduler) compose
│
├── prod/                    # Server deployment: docker-compose, Caddy (SSO gateway), deploy scripts — see prod/README.md
├── build_docker_*.bat       # Local build helper scripts
└── .github/workflows/
    └── release-dockerhub.yml  # CI/CD: builds and pushes images to Docker Hub
```

> **Not tracked by git** (listed in `.gitignore`):
> - `configDocker/` — credentials and per-instance configuration
> - `dataDocker/` — runtime persistence (state, output files, logs)

---

## Project types

### Batch scripts (R / Python)

Projects: `big-trades`, `count-trades`, `diff-prices`, `big-deposits`, `negative-equity`, `tt-statements`, `eq-keeper`

> `swap-updater` is **disabled and no longer relevant**: commented out in `prod/docker-compose.yml`, not run in
> production. Its code, Dockerfile and example are kept only for history.

- Run once, do their work, then exit (`restart: "no"` in docker-compose).
- Intended to be triggered on a schedule (cron, Task Scheduler, etc.).
- Each container reads config from `configDocker/` and writes results/state to `dataDocker/`.

**R projects** — entry point is `Rscript /app/main.R` (`tt-statements`: `main_daily.R` / `main_month.R`, one image)
**swap-updater** (disabled) — Python + .NET, entry point is `python3 main.py`

### Web dashboards (Shiny)

Projects: `aggr-data_App` (Aggregator Data), `user-data-App` (User Analytics)

- Run as persistent web services on port **3838**, behind Caddy + Authentik SSO (see `prod/README.md`).
- `aggr-data_App`: interactive UI for querying aggregator LP execution data from PostgreSQL.
- `user-data-App`: trading account analytics (TT, MT4, MT5) — traded volume, swap markup, commission.

---

## Volumes

Every container expects two bind-mounted directories:

| Path inside container | Host path (example)          | Mode | Purpose                   |
|-----------------------|------------------------------|------|---------------------------|
| `/app/configDocker`   | `./big-trades/configDocker`  | ro   | Config files, credentials |
| `/app/dataDocker`     | `./big-trades/dataDocker`    | rw   | Output files, state, logs |

`configDocker/` must be created manually and populated before first run. It is excluded from git to protect credentials.

### Typical configDocker contents (batch R projects)

```
configDocker/
├── config.yaml          # DB connection settings, report parameters
└── symbol_setups.csv    # (project-specific) symbol filter / setup table
```

### Typical dataDocker contents (written by the container)

```
dataDocker/
├── state.json           # Timestamp of last run, run counter
├── last_run.txt
└── task_exec_log.csv    # Execution log per run
```

---

## Secrets & environment variables (batch R projects)

Secrets (DB passwords, the HSM monitoring product key) are **never hardcoded** in `config.yaml` and **never baked into the image**. They live in the environment and are substituted into the config at runtime.

**How it works:**

- `configDocker/config.yaml` stores `${VAR}` placeholders, e.g. `password: ${MT4_PASSWORD}`, `productKey: ${HSM_PRODUCT_KEY}`.
- `main.R` loads the config via `load_config(cfg_path)` (from `source/common/helpFunctions.R`), which:
  1. parses the local `.env` next to the project root → `Sys.setenv()` (local runs only),
  2. loads the YAML,
  3. substitutes every `${VAR}` from the environment.
- Inside Docker the `.env` is absent; secrets arrive via the compose `environment:` block, so `load_config()` reads them straight from the container environment.
- The full config is printed to the job log as `cat(toJSON(redact_secrets(cfg), ...))` — every key named `password` / `secret` / `token` / `productKey` (case-insensitive) is masked as `***`, so secrets never leak into logs.
  (`eq-keeper` prints a short config header instead and the full config only with `--verbose`.)

**Variables per project:**

| Project | Env vars in compose `environment:` |
|---|---|
| `big-trades`, `count-trades`, `big-deposits`, `negative-equity` | `MT4_PASSWORD`, `MT5_PASSWORD`, `PG_PASSWORD`, `HSM_PRODUCT_KEY` |
| `diff-prices` (PostgreSQL only, no MariaDB) | `PG_PASSWORD`, `HSM_PRODUCT_KEY` |
| `tt-statements` (PostgreSQL only) | `PG_PASSWORD`, `HSM_PRODUCT_KEY` |
| `eq-keeper` (own PostgreSQL role `user_eq_keeper`) | `MT4_PASSWORD`, `MT5_PASSWORD`, `EQ_KEEPER_PG_PASSWORD`, `HSM_PRODUCT_KEY` |

Where each value lives:

| Location | Holds | In git? |
|---|---|---|
| `source/<project>/.env` | real values for **local** runs | no (`.gitignore`) |
| `.env` next to `docker-compose.yml` (server: `/opt/automation/jobs/.env`) | real values for **Docker** runs | no (server only, not in repo) |
| `examples/.env.example` | empty template | yes |

> Note: `prod/.env` is a **different** file — it stores only SSH parameters for the deploy `.bat` scripts (`SERVER`, `CADDY_CONTAINER`, `REMOTE_PROD_DIR`), **not** DB passwords or `HSM_PRODUCT_KEY`. Don't look for secrets there.

**`HSM_PRODUCT_KEY`** is the product key for the soft-fx Health Status Monitor (`monitoring.connection.productKey` in `config.yaml`). It is the **same value across all 7 batch jobs**, so a single variable name is used everywhere.

Because `configDocker/config.yaml` is gitignored (real hosts/users), deploying a config change means **copying the updated `config.yaml` to the server manually** — it does not arrive via `git pull`. See [`prod/README.md`](prod/README.md) for the deploy flow.

---

## Shared code

R projects share helpers from `source/common/`. These are copied into the image at `/common/` during the build and sourced at runtime:

```r
source('../common/PostgresHost.R')      # PostgreSQL connection helpers
source('../common/RMonitoringClient.R')
```

Python projects share helpers from `sourcePython/common/`, copied to `/common/` with `PYTHONPATH=/common:/app`.

---

## Building Docker images

### Locally (one project)

Run the `.bat` script from the repo root, or run the command directly:

```bat
docker build -t big-trades -f build/big-trades .
```

The build context is always the **repo root** (`.`), because Dockerfiles reference paths like `source/big-trades/` and `source/common/`.

> `configDocker/` and `dataDocker/` are excluded from the build context via `.dockerignore` — they are never baked into the image.

### CI/CD — GitHub Actions → Docker Hub

Workflow: `.github/workflows/release-dockerhub.yml`

Triggered by:
- A **GitHub Release** being published → builds all projects.
- **Manual dispatch** (`workflow_dispatch`) → choose a single project or `all`.

Published tags on Docker Hub (`softfx/tt-reporting`):

| Tag pattern                       | Example                           |
|-----------------------------------|-----------------------------------|
| `latest-<project>`                | `latest-big-trades`               |
| `<calver>-<project>`              | `2025.06.10-big-trades`           |
| `sha-<short_sha>-<project>`       | `sha-a1b2c3d-big-trades`          |
| `sha256-<short_digest>-<project>` | `sha256-abcdef012345-big-trades`  |

CalVer format: `YYYY.MM.DD` (first build of the day) or `YYYY.MM.DD.N` (subsequent builds on the same day).

---

## Running projects

### Option 1 — From Docker Hub (production / demo)

Use `examples/docker-compose.yml`. It pulls the latest image automatically (`pull_policy: always`).

Create the required directories for each project you want to run:

```
examples/
├── big-trades/
│   ├── configDocker/    ← create this, add config.yaml
│   └── dataDocker/      ← create this (empty is fine)
├── count-trades/
│   ├── configDocker/
│   └── dataDocker/
...
```

Run a single project:

```bat
cd examples
docker compose run --rm big-trades
```

Run all projects at once:

```bat
cd examples
docker compose up
```

### Option 2 — From a locally built image (development)

Each project's example folder contains `run_docker_local.bat` and a `docker-compose.yml` that references the local image tag.

```bat
REM 1. Build
docker build -t big-trades -f build/big-trades .

REM 2. Run
cd examples/big-trades
run_docker_local.bat
```

### Option 3 — Run an arbitrary command inside the container

```bat
docker compose run --rm --entrypoint sh big-trades-local -lc "R -q -e 'installed.packages()'"
```

### Updating an existing project

What you do depends on **what changed** (full procedure and helper scripts in [`prod/README.md`](prod/README.md#updating-an-existing-project)):

| What changed | Build image? | Copy to server? | Then |
|---|---|---|---|
| **Code** (`source/**`, Dockerfile) | ✅ yes (push → `release-dockerhub` → wait for green build) | only if `config.yaml` also changed | `deploy_product.bat` (pull + recreate) |
| **`config.yaml` only** | ❌ no | ✅ yes (gitignored — not in `git pull`) | `restart_product.bat` (re-reads mounted config) |
| **`.env` / `docker-compose.yml`** | ❌ no | ✅ yes | `deploy_product.bat` (needs **recreate**, not restart) |
| **Caddy files only** | ❌ no | ✅ yes | `reload-caddy.bat` |

Key points:
- **`config.yaml`, `.env`, and `docker-compose.yml` are not pushed to the server by `git pull`** — copy them manually.
- `restart_product.bat` only re-reads mounted `configDocker/`; it does **not** pick up new env vars. For `.env`/compose changes, use `deploy_product.bat` (recreates the container).

---

## Adding a new project

1. Create `source/<project-name>/` with at least `main.R` (or `main.py`).
2. Create `build/<project-name>` (Dockerfile, no extension). Use an existing Dockerfile as a template. Build context is always repo root.
3. Add an entry to `.github/workflows/release-dockerhub.yml` under `strategy.matrix.include`.
4. Create `examples/<project-name>/` with:
   - `docker-compose.yml` (local image)
   - `run_docker_local.bat`
   - `run_docker_example.bat`
5. Add a service entry to `examples/docker-compose.yml` (Docker Hub image).
6. Create `source/<project-name>/configDocker/` locally (do not commit), populate with required config files.
