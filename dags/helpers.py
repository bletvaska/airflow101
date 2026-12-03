import boto3
from airflow.sdk import BaseHook
from constants import RUSTFS_CONN_ID


def get_storage():
    conn = BaseHook.get_connection(RUSTFS_CONN_ID)
    storage = boto3.resource(
        "s3",
        endpoint_url=f"{conn.schema}://{conn.host}:{conn.port}",
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
    )
    return storage
