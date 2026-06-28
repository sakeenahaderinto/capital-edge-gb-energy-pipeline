# airflow_local/ — Local Airflow Demonstration Layer

This is the **demonstration** orchestration layer. The DAG here
(`dags/gb_energy_pipeline_dag.py`) runs the exact same `pipeline/`
code (extract → bronze → silver → load → gold) that
`cloud_function/main.py` runs in production — it exists to show real
Airflow orchestration skill (task graph, retries, the web UI) without
paying for an always-on Cloud Composer environment in the cloud. See
the DAG file's docstring and `docs/design_decisions.md` for the full
reasoning.

## Prerequisites

- Docker Desktop (or Docker Engine + Docker Compose) installed and
  running. Airflow needs **at least 4GB of memory** allocated to
  Docker — 8GB is more comfortable. If containers keep restarting,
  check Docker's resource settings first.
- A working `.env` file at the **repo root** (one level up from this
  folder) with real values for `GOOGLE_APPLICATION_CREDENTIALS`,
  `GCP_PROJECT_ID`, `BRONZE_BUCKET`, `BQ_DATASET` — the same one used
  by `scripts/test_end_to_end.py`.

## First-time setup

1. From the repo root, source your `.env` so the variables below are
   available to `docker compose`:
   ```bash
   cd ~/workspace/capitaledge-gb-energy-pipeline
   source .env
   ```

2. Move into this folder:
   ```bash
   cd airflow_local
   ```

3. (Linux/macOS only) Create a local `.env` here so Airflow's
   container writes files as your user instead of root:
   ```bash
   echo "AIRFLOW_UID=$(id -u)" > .env
   ```
   On Windows you can skip this — you'll just see a harmless warning
   about `AIRFLOW_UID` not being set.

4. Initialize the Airflow metadata database:
   ```bash
   docker compose up airflow-init
   ```
   Wait for it to finish and exit cleanly (look for the container
   exiting with code 0 after the migration output). Airflow 3.x has no
   `airflow users create` command — instead, SimpleAuthManager
   auto-generates a password for the `airflow` user on first startup
   and prints it to the webserver container's logs. There's nothing to
   pre-create; see step 6 below for how to retrieve it.

5. Start everything:
   ```bash
   docker compose up
   ```

6. In a **second terminal**, once the webserver container is up, find
   the auto-generated password:
   ```bash
   docker compose logs airflow-webserver | grep -A 2 "simple_auth_manager"
   ```
   or, more directly, read the generated file straight from inside the
   container:
   ```bash
   docker compose exec airflow-webserver cat /opt/airflow/simple_auth_manager_passwords.json.generated
   ```
   This prints something like `{"airflow": "<random-password>"}` — that
   password is what you log in with, paired with username `airflow`.
   It's regenerated each time the volumes are wiped
   (`docker compose down --volumes`), so re-check it after a full reset.

7. Open **http://localhost:8080** in your browser. Login: `airflow` /
   the password from step 6.

   Once logged in, check the **Health** panel on the Welcome page —
   all four components (MetaDatabase, Scheduler, Triggerer, Dag
   Processor) should show a green checkmark. If Dag Processor shows a
   red ✗, your DAG will never appear in the DAGs list no matter how
   correct the DAG file is — make sure `docker-compose.yaml` includes
   the `airflow-dag-processor` service (Airflow 3.x runs this as its
   own separate component, not bundled into the scheduler).

8. Find **`gb_energy_pipeline`** in the DAGs list. It's paused by
   default (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'`) —
   toggle it on, then click the ▶ (trigger) button to run it manually
   rather than waiting for the 6am daily schedule.

9. Click into the run and open the **Graph** view — this is the
   screenshot you want for your write-up, showing the linear
   `resolve_settlement_date → extract → bronze → silver → load →
   ensure_gold_views` flow with each task's status colored in.

## To run a backfill for a specific date

Trigger the DAG with a config JSON instead of the plain ▶ button:
```json
{"settlement_date": "2026-06-20"}
```
(In the UI: ▶ dropdown → "Trigger DAG w/ config".) This mirrors the
same optional `settlement_date` parameter `cloud_function/main.py`
accepts, for consistency between the two layers.

## Stopping / cleaning up

```bash
docker compose down                       # stop, keep data
docker compose down --volumes --remove-orphans   # full wipe, fresh start
```

## Troubleshooting

- **"At least 4GB of memory required" warning on startup** — increase
  Docker's memory allocation in Docker Desktop settings, then restart
  Docker.
- **Webserver keeps restarting** — almost always the memory issue
  above.
- **Tasks fail with `ModuleNotFoundError: No module named 'pipeline'`**
  — confirm the repo root is actually mounted (check the `volumes:`
  section in `docker-compose.yaml` — `../:/opt/airflow/project`) and
  that `PYTHONPATH: /opt/airflow/project` is set in the environment
  block. This is the exact same class of error fixed earlier when
  running scripts locally without `PYTHONPATH=.` set — same fix,
  different layer.
- **Tasks fail with a GCP credentials error** — same root cause as
  every other credentials issue in this project: confirm
  `GOOGLE_APPLICATION_CREDENTIALS` in the repo-root `.env` points to a
  real file, and that you `source .env` in the SAME terminal session
  before running `docker compose up` (environment variables don't
  carry over between terminal sessions).
- **DAG doesn't show up in the UI at all** — this usually means the
  DAG file failed to parse silently. Run
  `PYTHONPATH=. python tests/test_airflow_dag_smoke.py` from the repo
  root locally (outside Docker) first — it catches this exact failure
  mode without needing to dig through container logs.
- **`ModuleNotFoundError: No module named 'airflow.auth'` during
  `airflow db migrate`** — this means `AIRFLOW__CORE__AUTH_MANAGER` is
  pointing at the wrong module path. The correct path for Airflow
  3.0.2 is `airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager`
  (note `api_fastapi` in the path) — double check `docker-compose.yaml`
  matches exactly if you're editing it by hand.
- **Every task fails with `httpcore.ConnectError: [Errno 111]
  Connection refused`, and the Health panel shows everything green** —
  this is Airflow 3.x's split architecture: each task talks back to
  the API server over HTTP to report its own status, and by default
  it tries `http://localhost:8080/execution/` — which inside the
  scheduler/task container means ITS OWN loopback, not the separate
  `airflow-webserver` container where the API server actually runs.
  Fixed by setting `AIRFLOW__CORE__EXECUTION_API_SERVER_URL:
  'http://airflow-webserver:8080/execution/'` in the shared
  environment block — already present in the current
  `docker-compose.yaml`, but worth knowing if you ever rename the
  webserver service.