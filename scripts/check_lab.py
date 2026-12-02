from datetime import UTC, datetime

import boto3

storage = boto3.resource(
    "s3",
    endpoint_url="http://s3.3.124.204.52.sslip.io",
    aws_access_key_id="ucastnik",
    aws_secret_access_key="jahodka123",
)

now = datetime.now(UTC)
prefix = f"raw/ingest_date={now:%Y-%m-%d}/"
keys = [obj.key for obj in storage.Bucket("sensors").objects.filter(Prefix=prefix)]

print("buckety:       ", [bucket.name for bucket in storage.buckets.all()])
print("teraz UTC:     ", f"{now:%H:%M}")
print("posledná dávka:", keys[-1] if keys else "žiadna")

# storage.create_bucket('u-mirek')
