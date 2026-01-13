from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'daily_clickstream_aggregation',
    default_args=default_args,
    description='Aggregates clickstream data daily and checks data quality',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['ecommerce', 'analytics'],
) as dag:

    # 1. Data Quality Check: Ensure we have data for the previous day
    check_data_completeness = BigQueryCheckOperator(
        task_id='check_data_completeness',
        sql="""
        SELECT COUNT(*) 
        FROM `YOUR_PROJECT.ecommerce.clickstream_events`
        WHERE event_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
        """,
        use_legacy_sql=False,
    )

    # 2. Aggregation Logic: Summarize daily traffic by event type
    aggregate_daily_stats = BigQueryInsertJobOperator(
        task_id='aggregate_daily_stats',
        configuration={
            "query": {
                "query": """
                SELECT 
                    event_date,
                    event_type,
                    COUNT(*) as total_events,
                    COUNT(DISTINCT user_id) as unique_users
                FROM `YOUR_PROJECT.ecommerce.clickstream_events`
                WHERE event_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                GROUP BY 1, 2
                """,
                "destinationTable": {
                    "projectId": "YOUR_PROJECT",
                    "datasetId": "ecommerce",
                    "tableId": "daily_stats"
                },
                "writeDisposition": "WRITE_APPEND",
                "useLegacySql": False
            }
        }
    )


    # 3. Advanced Data Modeling: Sessionization (Run from SQL file)
    build_fact_sessions = BigQueryInsertJobOperator(
        task_id='build_fact_sessions',
        configuration={
            "query": {
                "query": "{% include 'sql/derived_tables.sql' %}",
                "useLegacySql": False,
                "parameterMode": "NAMED" # Good practice
            }
        }
    )

    # 4. Data Quality Check: Ensure no NULLs in critical columns in aggregation
    # (Checking the SOURCE table again for nulls as an example)
    check_nulls = BigQueryCheckOperator(
        task_id='check_nulls',
        sql="""
        SELECT COUNT(*)
        FROM `YOUR_PROJECT.ecommerce.clickstream_events`
        WHERE event_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
        AND (event_id IS NULL OR user_id IS NULL)
        """,
        use_legacy_sql=False,
    )
    
    # Re-ordering for logical flow
    check_data_completeness >> aggregate_daily_stats >> build_fact_sessions >> check_nulls
