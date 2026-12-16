from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "clickhouse_mart"

default_args = {
    "owner": "data-platform"
    ##"retries": 2
    ##"retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="build_fire_marts",
    default_args=default_args,
    description="Build fire map and stats marts from kanari events",
    schedule="0 8 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["kanari", "marts"],
) as dag:

    build_map_points = SQLExecuteQueryOperator(
        task_id="build_fire_map_points",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            INSERT INTO mart.fire_map_points
            SELECT
                toDate(first_seen) AS event_date,
                centroid_lon,
                centroid_lat,
                sum(count) AS count,
                max(max_frp) AS max_frp,
                max(max_conf) AS max_conf,
                max(confidence) AS confidence,
                uniq(satellites) AS satellites
            FROM (
                SELECT
                    first_seen,
                    centroid_lon,
                    centroid_lat,
                    count,
                    max_frp,
                    max_conf,
                    confidence,
                    arrayJoin(
                        arrayConcat(
                            if(viirs_count > 0, ['viirs'], []),
                            if(goes_count > 0, ['goes'], []),
                            if(mtg_count > 0, ['mtg'], [])
                        )
                    ) AS satellites
                FROM raw.fire_events
                WHERE first_seen >= now() - INTERVAL 2 DAY
            )
            GROUP BY event_date, centroid_lon, centroid_lat
        """,
    )

    build_stats_daily = SQLExecuteQueryOperator(
        task_id="build_fire_stats_daily",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            INSERT INTO mart.fire_stats_daily
            SELECT
                toDate(first_seen) AS stat_date,
                count() AS total_events,
                sum(count) AS total_detections,
                avg(max_frp) AS avg_frp_val,
                max(max_frp) AS max_frp_val,
                countIf(max_conf = 'h') AS high_confidence,
                uniq(
                    arrayJoin(
                        arrayConcat(
                            if(viirs_count > 0, ['viirs'], []),
                            if(goes_count > 0, ['goes'], []),
                            if(mtg_count > 0, ['mtg'], [])
                        )
                    )
                ) AS active_satellites,
                now() AS updated_at
            FROM raw.fire_events
            WHERE first_seen >= now() - INTERVAL 2 DAY
            GROUP BY stat_date
        """,
    )

    build_map_points >> build_stats_daily
