from io import BytesIO
from logging import getLogger

import boto3
import pandas as pd
import psycopg
from airflow.sdk import BaseHook, Variable
from apprise import Apprise
from constants import POSTGRES_CONN_ID, RUSTFS_CONN_ID

logger = getLogger(__name__)


def get_storage():
    conn = BaseHook.get_connection(RUSTFS_CONN_ID)
    storage = boto3.resource(
        "s3",
        endpoint_url=f"{conn.schema}://{conn.host}:{conn.port}",
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
    )
    return storage


def send_notification(title: str, body: str):
    # get receiver's url
    url = Variable.get("notification_url", default=None)
    if url is None:
        logger.warning("Variable notification_url is not set. Notification not sent.")
        return

    # send notification
    apprise = Apprise()
    apprise.add(url)
    if not apprise.notify(title=title, body=body):
        logger.warning(f"Notificiation to {url} could not be sent.")


def report_deadline(context: dict):
    dag_run = context["dag_run"]
    send_notification(
        title=f"{dag_run['dag_id']}: run missed its deadline",
        body=f"Run: {dag_run['logical_date']}\nDeadline: {context['deadline']['deadline_time']}\nThe run is still going, check it in Airflow.",
    )


def get_db():
    """
    Returns connection to PostgreSQL
    """
    conn = BaseHook.get_connection(POSTGRES_CONN_ID)
    return psycopg.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password,
    )


def read_parquet(bucket: str, key: str) -> pd.DataFrame:
    buck = get_storage().Bucket(bucket)
    obj = buck.Object(key)
    body = obj.get()["Body"].read()
    return pd.read_parquet(BytesIO(body))


def read_csv(bucket: str, key: str, compression: str | None = 'infer') -> pd.DataFrame:
    buck = get_storage().Bucket(bucket)
    obj = buck.Object(key)
    body = obj.get()["Body"].read()
    return pd.read_csv(BytesIO(body), compression=compression)

# def write_csv(bucket: str, key: str, df: pd.DataFrame, compression: str | None = None):
#     buffer = BytesIO()
#     df.to_csv(buffer, index=False, compression="gzip", date_format="%Y-%m-%dT%H:%M:%SZ")
#     bucket.put_object(Key=key, Body=buffer.getvalue())

def write_parquet(bucket: str, key: str, df: pd.DataFrame):
    buffer = BytesIO()
    df.to_parquet(buffer, index=False)
    get_storage().Bucket(bucket).put_object(Key=key, Body=buffer.getvalue())