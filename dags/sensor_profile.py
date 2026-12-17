import logging

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from helpers import read_parquet

sensors_clean = Asset("sensors_clean")
logger = logging.getLogger(__name__)


@task()
def store_profile():
    context = get_current_context()

    for event in context["triggering_asset_events"][sensors_clean]:
        bucket, key = event.extra["path"].split("/", 1)
        df = read_parquet(bucket, key)
        print(df)


@dag(
    "sensor_profile",
    dag_display_name="Sensor Profile",
    description="Saves the profile of every published hour.",
    schedule=[sensors_clean],
    start_date=pendulum.datetime(2026, 12, 1),
    tags=["sensors", "monitoring", "training", "dt"],
    catchup=True,
    max_active_runs=1,
)
def main():
    store_profile()


if __name__ == "__main__":
    main().test(logical_date=pendulum.parse("2027-12-09T12:00:00Z"))
else:
    main()
