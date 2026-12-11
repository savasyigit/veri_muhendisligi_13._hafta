## Architecture
```text
GitHub (csv) --> python on spark_client --> RustFS bucket --> python on spark_client --> PostgreSQL
                 load_df_to_s3.py           airflow-demo      read_df_from_s3_write_postgres.py
```
- Airflow does not process the data. It opens an SSH session to `spark_client` and starts the python applications there, in the right order.

## Requirements
- `spark_ssh_conn` connection: [05_ssh_connection.md](05_ssh_connection.md)
- `traindb` database: [04_db_connection_and_SQLExecuteQueryOperator.md](04_db_connection_and_SQLExecuteQueryOperator.md)
- `/dataops/airflowenv` virtualenv with `pandas sqlmodel psycopg2-binary boto3`: [06](06_how_to_write_db_with_python.md) and [07](07_how_to_write_and_read_s3_pandas.md)
- `airflow-demo` bucket. It is created in the notebook of 07. If you skipped it, create it from the RustFS console: http://localhost:9001 (dataops / Ankara06)

## Downloading and saving data to S3 python application (spark_client)
- scripts/load_df_to_s3.py
```python
import argparse
import io
import logging

import boto3
import pandas as pd
from botocore.config import Config

ap = argparse.ArgumentParser()

ap.add_argument("-ep", "--endpoint_url", required=True, type=str,
                help="S3 endpoint. Example: http://rustfs:9000")
ap.add_argument("-aki", "--aws_access_key_id", required=True, type=str,
                help="aws_access_key_id. Example: dataops")
ap.add_argument("-sak", "--aws_secret_access_key", required=True, type=str,
                help="aws_secret_access_key. Example: Ankara06")
ap.add_argument("-sfu", "--source_file_url", required=True, type=str,
                help="source_file_url. Example: https://github.com/erkansirin78/datasets/raw/master/Churn_Modelling.csv")
ap.add_argument("-key", "--bucket_key", required=True, type=str,
                help="The file path in the bucket. Example: dataops/ml/Churn_Modelling.csv")

args = vars(ap.parse_args())

endpoint_url = args['endpoint_url']
aws_access_key_id = args['aws_access_key_id']
aws_secret_access_key = args['aws_secret_access_key']
source_file_url = args['source_file_url']
bucket_key = args['bucket_key']


def get_s3_client():
    s3 = boto3.client('s3',
                      endpoint_url=endpoint_url,
                      aws_access_key_id=aws_access_key_id,
                      aws_secret_access_key=aws_secret_access_key,
                      config=Config(signature_version='s3v4'))
    return s3


def save_df_to_s3(df, bucket, key, s3):
    ''' Store file to s3'''
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    s3.put_object(Bucket=bucket, Key=key, Body=csv_buffer.getvalue())
    logging.info(f"{key} saved to s3 bucket {bucket}")


s3 = get_s3_client()
df = pd.read_csv(source_file_url)
save_df_to_s3(df=df, bucket='airflow-demo', key=bucket_key, s3=s3)
print(f"{len(df)} rows saved to s3://airflow-demo/{bucket_key}")
```

### Test run
```commandline
docker cp scripts/load_df_to_s3.py spark_client:/dataops
docker exec -it spark_client bash
source /dataops/airflowenv/bin/activate

python /dataops/load_df_to_s3.py -ep http://rustfs:9000 -aki dataops -sak Ankara06 -sfu https://github.com/erkansirin78/datasets/raw/master/Churn_Modelling.csv -key dataops/ml/Churn_Modelling.csv
```
- Output
```text
10000 rows saved to s3://airflow-demo/dataops/ml/Churn_Modelling.csv
```

## Reading data from S3 and saving postgresql python application (spark_client)
- scripts/read_df_from_s3_write_postgres.py
```python
import argparse
import logging

import boto3
import botocore
import pandas as pd
from botocore.config import Config
from sqlmodel import create_engine

ap = argparse.ArgumentParser()

ap.add_argument("-ep", "--endpoint_url", required=True, type=str,
                help="S3 endpoint. Example: http://rustfs:9000")
ap.add_argument("-aki", "--aws_access_key_id", required=True, type=str,
                help="aws_access_key_id. Example: dataops")
ap.add_argument("-sak", "--aws_secret_access_key", required=True, type=str,
                help="aws_secret_access_key. Example: Ankara06")
ap.add_argument("-key", "--bucket_key", required=True, type=str,
                help="The file path in the bucket. Example: dataops/ml/Churn_Modelling.csv")
ap.add_argument("-db", "--database_url", required=True, type=str,
                help="SQLAlchemy url. Example: postgresql+psycopg2://train:Ankara06@postgres:5432/traindb")

args = vars(ap.parse_args())


def get_s3_client():
    s3 = boto3.client('s3',
                      endpoint_url=args['endpoint_url'],
                      aws_access_key_id=args['aws_access_key_id'],
                      aws_secret_access_key=args['aws_secret_access_key'],
                      config=Config(signature_version='s3v4'))
    return s3


def load_df_from_s3(bucket, key, s3, sep=",", index_col=None, usecols=None):
    ''' Read a csv from a s3 bucket & load into pandas dataframe'''
    try:
        logging.info(f"Loading {bucket, key}")
        obj = s3.get_object(Bucket=bucket, Key=key)
        return pd.read_csv(obj['Body'], sep=sep, index_col=index_col, usecols=usecols, low_memory=False)
    except botocore.exceptions.ClientError as err:
        status = err.response["ResponseMetadata"]["HTTPStatusCode"]
        errcode = err.response["Error"]["Code"]
        if status == 404:
            logging.warning("Missing object, %s", errcode)
        elif status == 403:
            logging.error("Access denied, %s", errcode)
        else:
            logging.exception("Error in request, %s", errcode)
        raise


s3 = get_s3_client()
engine = create_engine(args['database_url'])

# Read csv file from the bucket and create pandas dataframe
df = load_df_from_s3(bucket='airflow-demo', key=args['bucket_key'], s3=s3)

# Do the necessary operations like transformation, join, clean and filter.

# Write pandas dataframe to postgresql table
df.to_sql('churn_modelling', con=engine, if_exists='replace')
print(f"{len(df)} rows written to the churn_modelling table")
```

### Test run
```commandline
docker cp scripts/read_df_from_s3_write_postgres.py spark_client:/dataops
docker exec -it spark_client bash
source /dataops/airflowenv/bin/activate

python /dataops/read_df_from_s3_write_postgres.py -ep http://rustfs:9000 -aki dataops -sak Ankara06 -key dataops/ml/Churn_Modelling.csv -db postgresql+psycopg2://train:Ankara06@postgres:5432/traindb
```
- Output
```text
10000 rows written to the churn_modelling table
```

## Define variables (Airflow UI)
- **Admin -> Variables -> Add Variable**

| Key | Value |
|:---|:---|
| endpoint_url | http://rustfs:9000 |
| aws_access_key_id | dataops |
| aws_secret_access_key | Ankara06 |
| key (the file path in the bucket) | dataops/ml/Churn_Modelling.csv |
| sqlalchemy_database_url | postgresql+psycopg2://train:Ankara06@postgres:5432/traindb |

- Airflow masks the value of a variable in the UI and in the logs when its key contains a word like `secret`, `password` or `token`.

## DAG file
- dags/08_s3_to_postgres_dag.py
- The variables are read with the `{{ var.value.<key> }}` template. The value is fetched when the task runs. `Variable.get()` at the top of the file would query the variable every time the dag-processor parses the file.
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

source_file_url = "https://github.com/erkansirin78/datasets/raw/master/Churn_Modelling.csv"

# {{ var.value.<key> }} reads an Airflow Variable when the task runs,
# so nothing sensitive is written in the DAG file.
s3_args = ("-ep {{ var.value.endpoint_url }} "
           "-aki {{ var.value.aws_access_key_id }} "
           "-sak {{ var.value.aws_secret_access_key }} "
           "-key {{ var.value.key }}")

with DAG('s3_to_postgres_dag', default_args=default_args, schedule='@once', catchup=False) as dag:
    t1 = SSHOperator(
        task_id="df_to_s3",
        command=f"""source /dataops/airflowenv/bin/activate &&
        python /dataops/load_df_to_s3.py {s3_args} -sfu {source_file_url}""",
        cmd_timeout=120,
        ssh_conn_id='spark_ssh_conn')

    t2 = SSHOperator(
        task_id='s3_to_postgres',
        command=f"""source /dataops/airflowenv/bin/activate &&
        python /dataops/read_df_from_s3_write_postgres.py {s3_args} -db {{{{ var.value.sqlalchemy_database_url }}}}""",
        cmd_timeout=120,
        ssh_conn_id='spark_ssh_conn')

    t1 >> t2
```

## Run and check
- Unpause `s3_to_postgres_dag`. Schedule is `@once`.
- The command with the real values is in the task log (**Rendered Templates** tab shows the command too).
```commandline
docker compose exec postgres psql -U train -d traindb -c "select count(*) from churn_modelling"
 count
-------
 10000
(1 row)
```
