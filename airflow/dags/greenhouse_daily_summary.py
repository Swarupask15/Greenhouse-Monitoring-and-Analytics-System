from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.operators.python import PythonOperator


def generate_daily_summary():
    hook = MySqlHook(mysql_conn_id="greenhouse_mysql")

    sql = """
    INSERT INTO daily_summary (
        summary_date,
        zone,
        avg_temperature,
        avg_humidity,
        avg_co2,
        avg_light,
        avg_voc,
        alert_count
        
    )
    SELECT
        DATE(s.timestamp) AS summary_date,
        s.zone,
        ROUND(AVG(s.temperature), 2),
        ROUND(AVG(s.humidity), 2),
        ROUND(AVG(s.co2), 2),
        ROUND(AVG(s.light), 2),
        ROUND(AVG(s.voc), 2),
        (
            SELECT COUNT(*)
            FROM alerts a
            WHERE a.zone = s.zone
            AND DATE(a.timestamp) = DATE(s.timestamp)
        )
    FROM sensor_readings s
    WHERE DATE(s.timestamp) = CURDATE() - INTERVAL 1 DAY
    GROUP BY DATE(s.timestamp), s.zone

    ON DUPLICATE KEY UPDATE
        avg_temperature = VALUES(avg_temperature),
        avg_humidity = VALUES(avg_humidity),
        avg_co2 = VALUES(avg_co2),
        avg_light = VALUES(avg_light),
        avg_voc = VALUES(avg_voc),
        alert_count = VALUES(alert_count);
    """

    hook.run(sql)


def generate_zone_summary():
    hook = MySqlHook(mysql_conn_id="greenhouse_mysql")

    sql = """
    INSERT INTO zone_summary (
        summary_date,
        zone,
        avg_temperature,
        avg_humidity,
        avg_co2,
        avg_light,
        avg_voc,
        total_alerts,
        health_status
    )
    SELECT
        DATE(s.timestamp),
        s.zone,
        ROUND(AVG(s.temperature), 2),
        ROUND(AVG(s.humidity), 2),
        ROUND(AVG(s.co2), 2),
        ROUND(AVG(s.light), 2),
        ROUND(AVG(s.voc), 2),
        (
            SELECT COUNT(*)
            FROM alerts a
            WHERE a.zone = s.zone
            AND DATE(a.timestamp) = DATE(s.timestamp)
        ),
        CASE
            WHEN AVG(s.temperature) > 40
                 OR AVG(s.humidity) < 30
                 OR AVG(s.humidity) > 80
                 OR AVG(s.co2) > 2000
                 OR AVG(s.voc) > 1500
            THEN 'WARNING'
            ELSE 'HEALTHY'
        END
    FROM sensor_readings s
    WHERE DATE(s.timestamp) = CURDATE() - INTERVAL 1 DAY
    GROUP BY DATE(s.timestamp), s.zone

    ON DUPLICATE KEY UPDATE
        avg_temperature = VALUES(avg_temperature),
        avg_humidity = VALUES(avg_humidity),
        avg_co2 = VALUES(avg_co2),
        avg_light = VALUES(avg_light),
        avg_voc = VALUES(avg_voc),
        total_alerts = VALUES(total_alerts),
        health_status = VALUES(health_status);
    """

    hook.run(sql)


default_args = {
    "owner": "greenhouse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="greenhouse_daily_summary",
    default_args=default_args,
    description="Generate daily greenhouse zone summaries",
    schedule="0 0 * * *",
    start_date=datetime(2026, 8, 1),
    catchup=False,
    tags=["greenhouse", "daily", "mysql"],
) as dag:

    daily_summary = PythonOperator(
        task_id="generate_daily_summary",
        python_callable=generate_daily_summary,
    )

    zone_summary = PythonOperator(
        task_id="generate_zone_summary",
        python_callable=generate_zone_summary,
    )

    daily_summary >> zone_summary