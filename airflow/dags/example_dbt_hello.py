"""
Placeholder DAG to verify Airflow UI and dbt availability.
Runs dbt debug from the mounted dbt project (used in smoke test).
"""

import os
import subprocess
from datetime import datetime
from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="example_dbt_hello",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    tags=["example", "dbt"],
)
@task.python(task_id="dbt_debug")
def example_dbt_debug() -> dict:
    # SDK tasks may not get **kwargs; use get_current_context() for XCom
    ctx = get_current_context()
    ti = ctx["ti"]  # pyright: ignore[reportTypedDictNotRequiredAccess]
    # #region agent log
    diagnostics: dict[str, dict[str, str | bool | list[str] | None] | None] = {
        "H2_env": None,
        "H3_profile": None,
        "H4_dbt_debug": None,
    }
    ti.xcom_push(key="agent_debug", value={"status": "started", **diagnostics})
    # #endregion
    diagnostics["H2_env"] = {
        "DBT_PROFILES_DIR": os.environ.get("DBT_PROFILES_DIR"),
        "POSTGRES_USER_set": "POSTGRES_USER" in os.environ,
        "POSTGRES_PASSWORD_set": "POSTGRES_PASSWORD" in os.environ,
    }
    profiles_dir = os.environ.get("DBT_PROFILES_DIR", "")
    profile_path = os.path.join(profiles_dir, "profiles.yml") if profiles_dir else ""
    # #region agent log
    diagnostics["H3_profile"] = {
        "profiles_dir": profiles_dir,
        "profile_path": profile_path,
        "exists": os.path.isfile(profile_path) if profile_path else False,
        "listdir_opt_dbt": (
            os.listdir("/opt/dbt") if os.path.isdir("/opt/dbt") else "not_a_dir"
        ),
    }
    # #endregion
    result = subprocess.run(
        ["dbt", "debug"],
        cwd="/opt/dbt",
        capture_output=True,
        text=True,
        env=os.environ,
    )
    # #region agent log
    diagnostics["H4_dbt_debug"] = {
        "returncode": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }
    ti.xcom_push(key="agent_debug", value=diagnostics)
    # #endregion
    if result.returncode != 0:
        raise RuntimeError(f"dbt debug failed: {result.stderr or result.stdout}")
    return diagnostics


example_dbt_debug()
