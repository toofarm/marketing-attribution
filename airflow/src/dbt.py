def dbt_test(tables: list[str]) -> str:
    """Run dbt tests on staging and intermediate; fails pipeline if schema/quality checks fail."""
    return f"cd /opt/dbt && dbt test --select {' '.join(tables)}"


def dbt_run(tables: list[str]) -> str:
    """Run dbt: tables and all downstream."""
    return f"cd /opt/dbt && dbt run --select {' '.join(tables)}"
