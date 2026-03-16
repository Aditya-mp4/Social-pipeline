"""
DAG: social_pipeline_transform
================================
Orchestrates the dbt transformation layer for the social media pipeline.

Schedule:  Every 15 minutes
Steps:
  1. dbt test  — validate raw source data quality
  2. dbt run   — execute staging + mart models
  3. dbt test  — validate output model quality
  4. log_stats — print row counts for monitoring

Owner: data-engineering
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# ── Config ─────────────────────────────────────────────────────────────────
DBT_DIR = "/opt/airflow/dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt"
DBT_CMD = f"dbt --profiles-dir {DBT_PROFILES_DIR} --project-dir {DBT_DIR}"

DB_CONN_STRING = (
    "postgresql://pipeline_user:pipeline_pass@postgres:5432/pipeline"
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

# ── DAG ────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="social_pipeline_transform",
    description="Run dbt transform layer for social media pipeline",
    default_args=DEFAULT_ARGS,
    start_date=days_ago(1),
    schedule_interval="*/15 * * * *",   # Every 15 minutes
    catchup=False,
    tags=["social", "dbt", "transform"],
    doc_md=__doc__,
) as dag:

    # ── Step 1: Source freshness check ─────────────────────────────────────
    check_source_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=f"{DBT_CMD} source freshness",
        doc_md="Checks that raw.social_posts has been updated recently.",
    )

    # ── Step 2: Test raw data quality ──────────────────────────────────────
    test_staging_sources = BashOperator(
        task_id="test_staging_sources",
        bash_command=f"{DBT_CMD} test --select staging",
        doc_md="Runs dbt tests on staging models (uniqueness, not-null, accepted values).",
    )

    # ── Step 3: Run staging models ─────────────────────────────────────────
    run_staging = BashOperator(
        task_id="run_staging",
        bash_command=f"{DBT_CMD} run --select staging",
        doc_md="Materialises staging views from raw.social_posts.",
    )

    # ── Step 4: Run mart models ────────────────────────────────────────────
    run_marts = BashOperator(
        task_id="run_marts",
        bash_command=f"{DBT_CMD} run --select marts",
        doc_md="Materialises analytics.posts_enriched and analytics.hashtag_trends.",
    )

    # ── Step 5: Test mart outputs ──────────────────────────────────────────
    test_marts = BashOperator(
        task_id="test_marts",
        bash_command=f"{DBT_CMD} test --select marts",
        doc_md="Validates mart output quality before the AI layer consumes it.",
    )

    # ── Step 6: Log row counts for monitoring ──────────────────────────────
    def log_pipeline_stats():
        import psycopg2

        conn = psycopg2.connect(DB_CONN_STRING)
        cur = conn.cursor()

        queries = {
            "raw.social_posts":              "SELECT COUNT(*) FROM raw.social_posts",
            "analytics.posts_enriched":      "SELECT COUNT(*) FROM analytics.posts_enriched",
            "analytics.posts_enriched (AI-ready)":
                "SELECT COUNT(*) FROM analytics.posts_enriched WHERE ready_for_ai",
            "analytics.hashtag_trends":      "SELECT COUNT(*) FROM analytics.hashtag_trends",
        }

        print("\n── Pipeline Stats ──────────────────────────────")
        for label, query in queries.items():
            cur.execute(query)
            count = cur.fetchone()[0]
            print(f"  {label:<42} {count:>8,} rows")
        print("────────────────────────────────────────────────\n")

        cur.close()
        conn.close()

    log_stats = PythonOperator(
        task_id="log_stats",
        python_callable=log_pipeline_stats,
        doc_md="Logs row counts for all pipeline tables to Airflow logs.",
    )

    # ── Task dependencies ──────────────────────────────────────────────────
    (
        check_source_freshness
        >> test_staging_sources
        >> run_staging
        >> run_marts
        >> test_marts
        >> log_stats
    )
