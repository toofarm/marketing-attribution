# Marketing Attribution Pipeline

Data gathering and transformations for marketing attribution.

## Local setup (Docker Compose)

1. Copy env and set required variables (do not commit real secrets):

   ```bash
   cp .env.example .env
   # Edit .env: POSTGRES_USER, POSTGRES_PASSWORD, AIRFLOW_UID, _AIRFLOW_WWW_USER_PASSWORD
   ```

2. Build and start:

   ```bash
   docker compose up --build
   ```

3. Wait for `airflow-init` to finish (one-off). Airflow UI: http://localhost:8080 (login: admin / value of `_AIRFLOW_WWW_USER_PASSWORD`).

4. **Smoke test**: In the Airflow UI, unpause and trigger the `example_dbt_hello` DAG. The single task runs `dbt debug` in the mounted dbt project; success confirms Postgres (attribution DB) and dbt work from the worker.