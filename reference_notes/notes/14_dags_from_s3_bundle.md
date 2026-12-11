# Reading DAGs from S3 (DAG bundle)

Until now Airflow read the DAG files from the local `dags` folder. In Airflow 3 a place that DAG files are read from is called a **DAG bundle**. Airflow can have more than one bundle at the same time:

| Bundle | Class | Reads DAG files from |
|:---|:---|:---|
| `dags-folder` (default) | `airflow.dag_processing.bundles.local.LocalDagBundle` | the local `dags` folder |
| `s3-dags` (added in this note) | `airflow.providers.amazon.aws.bundles.s3.S3DagBundle` | a prefix in an S3 bucket |

- The local `dags` folder keeps working. The DAGs of the earlier notes stay where they are; the S3 bundle is added next to it.
- The S3 bundle downloads the files of the prefix to `/tmp/airflow/dag_bundles/s3-dags/` in each Airflow container and syncs them every `refresh_interval` seconds. A file that is deleted from the bucket is deleted from that folder too.
- A `dag_id` must be unique across all the bundles. Do not put the same DAG to both places.

## 1. Create the connection to RustFS
- Airflow UI: **Admin -> Connections -> Add Connection**
```text
Connection ID : rustfs_conn
Connection Type: Amazon Web Services
AWS Access Key ID: dataops
AWS Secret Access Key: Ankara06
Extra Fields JSON: {"endpoint_url": "http://rustfs:9000", "region_name": "us-east-1"}
```
- `endpoint_url` sends the requests to RustFS instead of AWS.

## 2. The DAG file
- s3_dags/hello_s3_dag.py (it is not in the `dags` folder on purpose)
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 10, 11),
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

# This file is not in the local dags folder. Airflow reads it from the s3://airflow-dags/dags/ prefix.
with DAG('hello_s3_dag', default_args=default_args, schedule='@once', catchup=False) as dag:
    t1 = BashOperator(task_id='hello', bash_command='echo "Hello! This DAG was read from S3."')

    t2 = BashOperator(task_id='where_am_i', bash_command='echo "DAG file: {{ dag.fileloc }}"')

    t1 >> t2
```

## 3. Create the bucket and upload the DAG file
- Bucket: `airflow-dags`, prefix: `dags`
- From the RustFS console: http://localhost:9001 (dataops / Ankara06). Create the `airflow-dags` bucket, create the `dags` folder in it and upload `hello_s3_dag.py` to the folder.
- Or with python. `boto3` is installed in the Airflow image, so the script runs in an Airflow container and reads the DAG file from stdin:
  - s3_dags/upload_dag_to_s3.py
```python
import sys

import boto3

BUCKET = 'airflow-dags'
PREFIX = 'dags'

# usage: python upload_dag_to_s3.py <file name in the bucket> < <local dag file>
file_name = sys.argv[1]

s3 = boto3.client('s3',
                  endpoint_url='http://rustfs:9000',
                  aws_access_key_id='dataops',
                  aws_secret_access_key='Ankara06')

if BUCKET not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
    s3.create_bucket(Bucket=BUCKET)

s3.put_object(Bucket=BUCKET, Key=f'{PREFIX}/{file_name}', Body=sys.stdin.buffer.read())
print(f'uploaded s3://{BUCKET}/{PREFIX}/{file_name}')
```
```commandline
docker compose cp s3_dags/upload_dag_to_s3.py airflow-scheduler:/tmp/upload_dag_to_s3.py

docker compose exec -T airflow-scheduler python /tmp/upload_dag_to_s3.py hello_s3_dag.py < s3_dags/hello_s3_dag.py
uploaded s3://airflow-dags/dags/hello_s3_dag.py
```

## 4. Add the S3 bundle to Airflow
- The bundles are defined with `AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST`. It is in `docker-compose.yaml` as a comment. Uncomment it (delete the `# ` at the beginning of the lines):
```yaml
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
      [
        {"name": "dags-folder",
         "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
         "kwargs": {}},
        {"name": "s3-dags",
         "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
         "kwargs": {"aws_conn_id": "rustfs_conn", "bucket_name": "airflow-dags", "prefix": "dags", "refresh_interval": 30}}
      ]
```
- The setting replaces the default list. If `dags-folder` is not in the list, Airflow stops reading the local `dags` folder.
- Recreate the Airflow containers with the new setting:
```commandline
docker compose up -d
```

### Why the connection and the bucket come first
- The S3 bundle checks the bucket and the prefix when it starts. If one of them is missing, the dag-processor logs `Error initializing bundle s3-dags` and keeps reading the local `dags` folder.
- The bundle reads the connection once, when the container starts. If you create or change `rustfs_conn` later, restart the containers: `docker compose restart airflow-dag-processor airflow-scheduler`
```commandline
docker compose logs airflow-dag-processor | grep s3-dags
```

## 5. List dags
```commandline
docker compose exec airflow-scheduler airflow dags list

dag_id       | fileloc                                          | owners  | is_paused | bundle_name | bundle_version
=============+==================================================+=========+===========+=============+===============
hello_s3_dag | /tmp/airflow/dag_bundles/s3-dags/hello_s3_dag.py | airflow | True      | s3-dags     | None
my_dag       | /opt/airflow/dags/01_my_dag.py                   | airflow | True      | dags-folder | None
...
```
- `bundle_name` shows where each DAG comes from.

## 6. Run
- Unpause `hello_s3_dag` in the UI. The log of the `where_am_i` task:
```text
DAG file: /tmp/airflow/dag_bundles/s3-dags/hello_s3_dag.py
```

## 7. Deploy a new DAG without touching the Airflow server
- Upload one more file to the bucket. No restart and no copy to the server is needed; the DAG is in the list after the next refresh (30 seconds).
```commandline
sed "s/hello_s3_dag/hello_s3_dag_v2/" s3_dags/hello_s3_dag.py | docker compose exec -T airflow-scheduler python /tmp/upload_dag_to_s3.py second_dag.py

docker compose exec airflow-scheduler airflow dags list | grep s3-dags
hello_s3_dag    | /tmp/airflow/dag_bundles/s3-dags/hello_s3_dag.py | airflow | False     | s3-dags     | None
hello_s3_dag_v2 | /tmp/airflow/dag_bundles/s3-dags/second_dag.py   | airflow | True      | s3-dags     | None
```

## Local folder or S3?
- Local folder: the DAG files must be on the disk of every Airflow machine (scheduler, dag-processor, workers). Simple on one machine, hard to keep in sync on many.
- S3 bundle: every component downloads the same files from one bucket. A CI/CD pipeline deploys a DAG by uploading a file. `S3DagBundle` does not support versioning (`bundle_version` is `None`); `GitDagBundle` does.
