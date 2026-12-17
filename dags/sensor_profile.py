import logging

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from constants import DB_SCHEMA
from helpers import get_db, read_parquet

sensors_clean = Asset("sensors_clean")
logger = logging.getLogger(__name__)


@task(
    task_display_name="Store Profile"
)
def store_profile():
    context = get_current_context()

    for event in context["triggering_asset_events"][sensors_clean]:
        bucket, key = event.extra["path"].split("/", 1)
        df = read_parquet(bucket, key)
        data_hour = pendulum.parse(event.extra["data_hour"])

        # create profile
        profile = df.groupby("moteid").agg(
            measurements=("temperature", "size"),
            temp_min=("temperature", "min"),
            temp_avg=("temperature", "mean"),
            temp_max=("temperature", "max"),
            humidity_avg=("humidity", "mean"),
        )

        # one row for each sensor
        rows = []
        for moteid, stats in profile.iterrows():
            row = (
                data_hour,
                int(moteid),
                int(stats.measurements),
                float(stats.temp_min),
                float(stats.temp_avg),
                float(stats.temp_max),
                float(stats.humidity_avg),
            )
            rows.append(row)

        with get_db() as db:
            # a repeated run of the same hour replaces its profile
            db.execute(
                f"DELETE FROM {DB_SCHEMA}.batch_profile WHERE data_hour = %s",
                (data_hour,),
            )
            db.cursor().executemany(
                f"""INSERT INTO {DB_SCHEMA}.batch_profile
                    (data_hour, moteid, measurements, temp_min, temp_avg, temp_max, humidity_avg)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                rows,
            )

        logger.info(f"{data_hour:%Y-%m-%d %H}:00: {len(rows)} sensors -> {DB_SCHEMA}.batch_profile")


@dag(
    "sensor_profile",
    dag_display_name="Sensor Profile",
    description="Saves the profile of every published hour.",
    schedule=[sensors_clean],
    start_date=pendulum.datetime(2026, 12, 1),
    tags=["sensors", "monitoring", "training", "dt"],
    catchup=False,
    max_active_runs=1,
)
def main():
    store_profile()


if __name__ == "__main__":
    main().test(logical_date=pendulum.parse("2027-12-09T12:00:00Z"))
else:
    main()
