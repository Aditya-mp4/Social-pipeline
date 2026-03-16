"""
DAG: social_pipeline_ai
=========================
Orchestrates the AI enrichment layer:
  1. Run sentiment + summary processor (batch Claude API calls)
  2. Run RAG trend summariser (every hour)
  3. Log AI processing stats

Schedule: Every 15 minutes for sentiment, hourly for trends.
"""

from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

# ── DAG 1: Sentiment processor (every 15 min) ──────────────────────────────
with DAG(
    dag_id="social_pipeline_ai_sentiment",
    description="Batch sentiment + summary enrichment via Claude API",
    default_args=DEFAULT_ARGS,
    start_date=days_ago(1),
    schedule_interval="*/15 * * * *",
    catchup=False,
    tags=["social", "ai", "sentiment"],
) as sentiment_dag:

    def run_sentiment_processor():
        import sys
        sys.path.insert(0, "/opt/airflow")
        from ai_layer.processors.sentiment_processor import (
            get_connection, ensure_schema, fetch_unprocessed, process_batch
        )
        conn = get_connection()
        ensure_schema(conn)
        posts = fetch_unprocessed(conn, limit=50)
        if posts:
            n = process_batch(conn, posts)
            print(f"Processed {n} posts")
        else:
            print("No unprocessed posts found")
        conn.close()

    process_sentiment = PythonOperator(
        task_id="process_sentiment",
        python_callable=run_sentiment_processor,
    )

    def log_sentiment_stats():
        import psycopg2
        conn = psycopg2.connect(
            host="postgres", port=5432, dbname="pipeline",
            user="pipeline_user", password="pipeline_pass"
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT sentiment, COUNT(*) as count
            FROM analytics.ai_enriched
            GROUP BY sentiment ORDER BY count DESC;
        """)
        print("\n── Sentiment Distribution ──")
        for row in cur.fetchall():
            print(f"  {row[0]:<12} {row[1]:>6,}")
        cur.close()
        conn.close()

    log_stats = PythonOperator(
        task_id="log_stats",
        python_callable=log_sentiment_stats,
    )

    process_sentiment >> log_stats


# ── DAG 2: RAG trend summariser (hourly) ──────────────────────────────────
with DAG(
    dag_id="social_pipeline_ai_trends",
    description="Hourly RAG trend summary via Claude API + pgvector",
    default_args=DEFAULT_ARGS,
    start_date=days_ago(1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["social", "ai", "rag", "trends"],
) as trends_dag:

    def run_trend_summariser(**context):
        import sys
        import json
        sys.path.insert(0, "/opt/airflow")
        from ai_layer.rag.trend_summariser import run_rag_pipeline

        result = run_rag_pipeline(hours=1)

        if "error" in result:
            print(f"No trends: {result['error']}")
            return

        print("\n── Trend Summary ────────────────────────────────")
        print(f"  Headline:     {result.get('headline')}")
        print(f"  Summary:      {result.get('summary')}")
        print(f"  Top topics:   {result.get('top_topics')}")
        print(f"  Sentiment:    {result.get('sentiment_mix')}")
        print(f"  Posts used:   {result.get('post_count')}")
        print(f"  Confidence:   {result.get('confidence')}")
        print("─────────────────────────────────────────────────\n")

        # Push to XCom for downstream tasks
        return json.dumps(result)

    generate_trends = PythonOperator(
        task_id="generate_trend_summary",
        python_callable=run_trend_summariser,
        do_xcom_push=True,
    )

    generate_trends
