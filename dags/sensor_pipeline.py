from airflow.sdk import dag
from pendulum import datetime


@dag(
    'sensor_pipeline',
    dag_display_name='Sensor Pipeline',
    description='Cleans sensor data every hour.',
    schedule='0 * * * *',
    start_date=datetime(2026, 12, 1),
    tags = ['sensors', 'monitoring', 'training', 'dt'],
    catchup=False,
    max_active_runs=1,
)
def main():
    pass

if __name__ == '__main__':
    main().test()
else:
    main()
