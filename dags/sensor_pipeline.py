from datetime import timedelta
from io import BytesIO
from logging import getLogger

import pandas as pd
import pendulum
from airflow.sdk import (
    Asset,
    DeadlineAlert,
    DeadlineReference,
    SyncCallback,
    dag,
    get_current_context,
    task,
)
from airflow.sdk.exceptions import AirflowFailException
from checks import run_contracts
from constants import DB_SCHEMA, MY_BUCKET, SENSORS_BUCKET
from helpers import (
    get_db,
    get_storage,
    read_csv,
    read_parquet,
    report_deadline,
    send_notification,
    write_parquet,
)

logger = getLogger(__name__)
sensors_clean = Asset("sensors_clean")

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,
    "execution_timeout": timedelta(minutes=5),
    "on_failure_callback": "report_failure",
}


def report_failure(context: dict):
    ti = context["ti"]
    logger.error(f"FAILED {ti.dag_id}.{ti.task_id} for {context['logical_date']}")
    logger.error(f"Reason: {context['exception']}")
    logger.error(f"Log: {ti.log_url}")

    send_notification(
        title=f"FAILED {ti.dag_id}.{ti.task_id} for {context['logical_date']}",
        body=f"Reason: {context['exception']}\nLog: {ti.log_url}",
    )


def get_now():
    context = get_current_context()
    logical_date = context["logical_date"]
    return logical_date.subtract(hours=1)


@task(task_display_name="Extract Data")
def extract_data() -> str:
    """
    Merges all batches from previous hour into one file in my bucket
    """
    now = get_now()
    prefix = f"raw/ingest_date={now:%Y-%m-%d}/ingest_hour={now:%H}/"

    # create S3 connection hook
    storage = get_storage()
    sensors = storage.Bucket(SENSORS_BUCKET)

    # read all csv batches and append them to list of all bathes
    batches = []
    for obj in sensors.objects.filter(Prefix=prefix):
        body = obj.get()["Body"]
        batch = pd.read_csv(body)

        # if file is empty (dataframe), then fail
        if batch.empty:
            logger.warning(f"Empty batch {SENSORS_BUCKET}/{obj.key}. Skipping.")
            continue

        batches.append(batch)

    # merging/contatenation of all batches to one dataframe
    if len(batches) == 0:
        raise AirflowFailException(f"No data in {SENSORS_BUCKET}/{prefix}")
    df = pd.concat(batches)

    # log range of event_times
    times = pd.to_datetime(df["event_time"], format="mixed", errors="coerce")
    logger.info(f"event_time from {times.min()} to {times.max()}")

    # if number of batches is less than 60, then warning
    if len(batches) < 60:
        logger.warning(f"Only {len(batches)} of 60 batches, some are missing.")

    # upload concatenated batch file
    key = f"staging/{now:%Y-%m-%d}/{now:%H}/raw.csv.gz"
    bucket = storage.Bucket(MY_BUCKET)

    # upload dataset to storage
    buffer = BytesIO()
    df.to_csv(buffer, index=False, compression="gzip", date_format="%Y-%m-%dT%H:%M:%SZ")
    bucket.put_object(Key=key, Body=buffer.getvalue())

    # final log
    logger.info(f"{len(batches)} batches, {len(df)} rows -> {MY_BUCKET}/{key}")

    return key


@task(
    task_display_name="Clean Data",
    retries=0,
)
def clean_data(key: str):
    """
    Cleans the data the same way as in the notebook sensor.data.ipynb
    """
    # get ready
    storage = get_storage()
    # bucket = storage.Bucket(MY_BUCKET)

    # stiahnite objekt s klucom key z vasho bucket-u (raw.csv.gz)
    # obj = bucket.Object(key)
    # body = obj.get()["Body"]
    # df = pd.read_csv(body, compression="gzip")
    df = read_csv(MY_BUCKET, key, "gzip")
    rows = len(df)

    # vycistite ho
    # drop lines with missing values
    df = df.dropna(subset=["ingested_at", "event_time", "moteid", "temperature"])

    # drop entries with moteid out of range <1, 54>
    df = df.loc[df["moteid"].between(1, 54)]

    # drop entries with invalid physical values
    df = df.loc[df["temperature"].between(10, 35) & df["humidity"].between(0, 100)]

    # fix types
    df["temperature"] = df["temperature"].astype("float32")
    df["humidity"] = df["humidity"].astype("float32")
    df["light"] = df["light"].astype("float32")
    df["voltage"] = df["voltage"].astype("float32")
    df["moteid"] = df["moteid"].astype("int").astype("category")

    # convert date-time types
    df["event_time"] = pd.to_datetime(df["event_time"], format="mixed", errors="coerce")
    df["ingested_at"] = pd.to_datetime(
        df["ingested_at"], format="mixed", errors="coerce"
    )

    # ulozit do parquet
    key = key.replace("raw.csv.gz", "clean.parquet")
    write_parquet(MY_BUCKET, key, df)

    # log status
    removed = rows - len(df)
    share = removed / rows
    logger.info(f"{rows} rows -> {len(df)} rows, removed {removed} ({share:.1%})")
    logger.info(f"{df['moteid'].nunique()} sensors in the clean data")

    # too many removed rows?
    if share > 0.2:
        logger.warning(f"Remove {share:.1%} of rows, more than 20%")

    return key


@task(task_display_name="Audit Data")
def audit_data(key: str) -> list[dict]:
    # read raw.csv.gz
    raw_key = key.replace("clean.parquet", "raw.csv.gz")
    raw = read_csv(MY_BUCKET, raw_key, "gzip")

    # read clean.parquet
    clean = read_parquet(MY_BUCKET, key)

    # verify dataframe with contract
    # soda contract verify --data-source ds.yaml --contract raw.yaml
    results = run_contracts(
        {"raw": raw, "clean": clean},  # co
        ["raw.yaml", "clean.yaml"],  # cim
    )

    # log results
    for result in results:
        message = f"{result['check']}: {result['value']} (threshold {result['threshold']}) {result['status']}"
        if result["status"] == "pass":
            logger.info(message)
        else:
            logger.warning(message)

    return results


@task.branch(task_display_name="Choose Path")
def choose_path(results: list[dict]) -> str:
    # if nekvalitne data, then fail
    failed = []
    for result in results:
        if result["status"] == "fail":
            failed.append(result["check"])

    # if at least one failed, then quarantine
    if len(failed) > 0:
        logger.warning(f"Audit failed: {', '.join(failed)}")
        return "quarantine_data"

    return "publish_data"


@task(
    task_display_name="Publish Data",
    outlets=[sensors_clean],
)
def publish_data(key: str):
    # get ready
    storage = get_storage()

    # prepare target key (destination)
    _, date, hour, _ = key.split("/")
    target = f"clean/{date}/{hour}.parquet"

    # upload object to MY_BUCKET/clean/YYYY-MM-DD/HH.parquet
    copy_source = {"Bucket": MY_BUCKET, "Key": key}
    storage.meta.client.copy(copy_source, MY_BUCKET, target)

    # log status
    published = storage.Object(MY_BUCKET, target)
    logger.info(
        f"Published {MY_BUCKET}/{target}, {published.content_length / 1024:.1f} KiB"
    )

    # extra details for the asset event
    df = read_parquet(MY_BUCKET, target)
    context = get_current_context()
    outlet = context['outlet_events'][sensors_clean]
    outlet.extra = {
        'data_hour': f'{date} {hour}:00:00',
        'rows': len(df),
        'sensors': df['moteid'].nunique(),
        'path': f'{MY_BUCKET}/{target}',
    }
    from pprint import pprint
    pprint(outlet)


@task(task_display_name="Quarantine Data")
def quarantine_data(key: str):
    raw_key = key.replace("clean.parquet", "raw.csv.gz")

    # prepare target key/path
    _, date, hour, _ = raw_key.split("/")
    target = f"quarantine/{date}/{hour}.csv.gz"

    # upload object to MY_BUCKET/quarantine/YYYY-MM-DD/HH.csv.gz
    copy_source = {"Bucket": MY_BUCKET, "Key": raw_key}
    get_storage().meta.client.copy(copy_source, MY_BUCKET, target)

    raise AirflowFailException(f"Data failed the audit, moved to {target}.")


@task(task_display_name="Store Results")
def store_results(results: list[dict]):
    # get ready
    context = get_current_context()
    dag_id = context["dag"].dag_id
    data_hour = context["logical_date"].start_of("hour")

    # one row for each result
    rows = []
    for result in results:
        row = (
            dag_id,
            context["run_id"],
            context["logical_date"],
            data_hour,
            result["check"],
            result["value"],
            result["threshold"],
            result["status"],
        )
        rows.append(row)

    # connect to db
    with get_db() as db:
        # delete existing/previous entry
        db.execute(
            f"DELETE FROM {DB_SCHEMA}.dq_results WHERE dag_id=%s AND data_hour=%s",
            (dag_id, data_hour),
        )

        # insert into db all results
        db.cursor().executemany(
            f"""INSERT INTO {DB_SCHEMA}.dq_results 
            (dag_id, run_id, logical_date, data_hour, check_name, metric_value, threshold, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            rows,
        )

    logger.info(f'{len(rows)} results -> {DB_SCHEMA}.dq_results')


@dag(
    "sensor_pipeline_3",
    dag_display_name="Sensor Pipeline",
    description="Cleans sensor data every hour.",
    schedule="@hourly",  # 0 * * * *
    start_date=pendulum.datetime(2026, 12, 1),
    tags=["sensors", "monitoring", "training", "dt"],
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=timedelta(seconds=30),
        callback=SyncCallback(report_deadline),
    ),
)
def main():
    raw = extract_data()
    clean = clean_data(raw)
    results = audit_data(clean)
    choose_path(results) >> [publish_data(clean), quarantine_data(clean)]
    store_results(results)


if __name__ == "__main__":
    main().test(
        logical_date=pendulum.parse("2027-12-09T12:00:00Z")
        # logical_date=pendulum.datetime(2026, 12, 1, 12, 0, 0, tz='UTC')
    )
else:
    main()
