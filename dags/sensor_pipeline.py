from airflow.sdk import dag, task
from pendulum import datetime


@task(task_display_name="Extract Data")
def extract_data():
    pass


@task(task_display_name="Clean Data")
def clean_data():
    pass


@task(task_display_name="Publish Data")
def publish_data():
    pass


@dag(
    "sensor_pipeline",
    dag_display_name="Sensor Pipeline",
    description="Cleans sensor data every hour.",
    schedule="0 * * * *",
    start_date=datetime(2026, 12, 1),
    tags=["sensors", "monitoring", "training", "dt"],
    catchup=False,
    max_active_runs=1,
)
def main():
    extract_data() >> clean_data() >> publish_data()


if __name__ == "__main__":
    main().test()
else:
    main()
