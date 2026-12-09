from logging import getLogger

import boto3
from airflow.sdk import BaseHook, Variable
from apprise import Apprise
from constants import RUSTFS_CONN_ID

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
    from pprint import pprint

    dag_run = context["dag_run"]
    pprint(dag_run)
    pprint(context["deadline"])

    send_notification(
        title=f"{dag_run['dag_id']}: run missed its deadline",
        body=f"Run: {dag_run['logical_date']}\nDeadline: {context['deadline']['deadline_time']}\nThe run is still going, check it in Airflow.",
    )
