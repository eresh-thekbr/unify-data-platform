# Databricks notebook source
# MAGIC %md
# MAGIC # DCA: create schema, Volume and tables
# MAGIC Runs every `sql/*.sql` file in name order with `${env}` replaced. Statements are `IF NOT EXISTS`,
# MAGIC and `ADD COLUMNS` for a column that already exists is skipped, so reruns are safe.

# COMMAND ----------

from pathlib import Path

dbutils.widgets.text("env", "dev")
env = dbutils.widgets.get("env")
assert env in ("dev", "qa", "prod"), f"env must be dev, qa or prod, got {env!r}"

SQL_DIRECTORY = Path.cwd().parent / "sql"

# COMMAND ----------

def sql_statements(sql_text: str) -> list[str]:
    """Drop comment lines and split on ';'."""
    code_lines = [line for line in sql_text.splitlines() if not line.strip().startswith("--")]
    return [statement.strip() for statement in "\n".join(code_lines).split(";") if statement.strip()]


def run_statement(statement: str) -> None:
    """Run one statement. Databricks has no ADD COLUMN IF NOT EXISTS, so a column added on an earlier run is skipped."""
    try:
        spark.sql(statement)
    except Exception as error:
        if "FIELD_ALREADY_EXISTS" not in str(error):
            raise


for sql_file in sorted(SQL_DIRECTORY.glob("*.sql")):
    for statement in sql_statements(sql_file.read_text().replace("${env}", env)):
        run_statement(statement)
    print(f"Applied {sql_file.name}")
