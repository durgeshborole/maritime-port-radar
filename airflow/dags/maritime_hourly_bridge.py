import io
import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="maritime_hourly_lakehouse_bridge",
    description="Sync hourly compacted AIS Parquet files from AWS S3 to Databricks Unity Catalog Volumes",
    schedule="@hourly",
    start_date=datetime(2026, 11, 27, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["maritime", "s3", "databricks"],
)
def maritime_hourly_lakehouse_bridge():

    @task
    def discover_latest_s3_batches() -> dict:
        import boto3

        bucket = os.environ["S3_BUCKET"]
        region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        s3 = boto3.client("s3", region_name=region)

        latest_files = {}
        for topic in ["positions", "ship_static"]:
            resp = s3.list_objects_v2(Bucket=bucket, Prefix=f"raw/{topic}/")
            contents = resp.get("Contents", [])
            parquet_objs = [o for o in contents if o["Key"].endswith(".parquet")]
            if parquet_objs:
                newest = max(parquet_objs, key=lambda o: o["LastModified"])
                latest_files[topic] = {
                    "s3_key": newest["Key"],
                    "filename": newest["Key"].split("/")[-1],
                    "size_bytes": newest["Size"],
                }

        print(f"Discovered latest S3 Parquet batches: {latest_files}")
        if not latest_files:
            raise ValueError(f"No Parquet files found yet in s3://{bucket}/raw/. Wait 5 mins for first flush.")
        return latest_files

    @task
    def upload_to_databricks_volume(batches: dict) -> dict:
        host = os.environ.get("DATABRICKS_HOST", "").strip()
        token = os.environ.get("DATABRICKS_TOKEN", "").strip()

        if not host or not token:
            print("DATABRICKS_HOST / DATABRICKS_TOKEN not set yet (Phase 3). Skipping upload cleanly.")
            return {"status": "skipped_no_credentials", "uploaded": []}

        import boto3
        from databricks.sdk import WorkspaceClient

        bucket = os.environ["S3_BUCKET"]
        region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        s3 = boto3.client("s3", region_name=region)
        w = WorkspaceClient(host=host, token=token)

        uploaded = []
        for topic, info in batches.items():
            obj = s3.get_object(Bucket=bucket, Key=info["s3_key"])
            data = io.BytesIO(obj["Body"].read())
            volume_path = f"/Volumes/maritime/raw/ais_landing/{topic}/{info['filename']}"
            w.files.upload(volume_path, data, overwrite=True)
            print(f"Uploaded s3://{bucket}/{info['s3_key']} -> {volume_path}")
            uploaded.append(volume_path)

        return {"status": "uploaded", "uploaded": uploaded}

    @task
    def trigger_databricks_job(upload_result: dict) -> str:
        job_id = os.environ.get("DATABRICKS_JOB_ID", "").strip()
        host = os.environ.get("DATABRICKS_HOST", "").strip()
        token = os.environ.get("DATABRICKS_TOKEN", "").strip()

        if upload_result.get("status") != "uploaded" or not job_id:
            print("DATABRICKS_JOB_ID not set yet (Phase 3). Skipping job trigger cleanly.")
            return "skipped"

        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient(host=host, token=token)
        run = w.jobs.run_now(job_id=int(job_id))
        print(f"Triggered Databricks Job {job_id} -> run_id={run.run_id}")
        return str(run.run_id)

    batches = discover_latest_s3_batches()
    upload_res = upload_to_databricks_volume(batches)
    trigger_databricks_job(upload_res)


maritime_hourly_lakehouse_bridge()
