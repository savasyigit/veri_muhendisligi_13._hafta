## Spark application
- scripts/spark_example.py
```python
from pyspark.sql import SparkSession, functions as F
import time

spark = SparkSession.builder.appName("Spark Airflow Example").getOrCreate()

df = spark.range(0, 10000)

df.show(50)

time.sleep(10)

spark.stop()
```
- Copy spark_example.py to spark_client container
```commandline
docker cp scripts/spark_example.py spark_client:/dataops
docker exec -it spark_client bash
```
### Permissions
```commandline
chown ssh_train:root /dataops/spark_example.py
```

- Test app
```commandline
su - ssh_train

/opt/spark/bin/spark-submit /dataops/spark_example.py
```

## DAG file
- Requirement: `spark_ssh_conn` connection, see [05_ssh_connection.md](05_ssh_connection.md)
- dags/12_spark_submit_dag.py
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

with DAG('spark_submit_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = SSHOperator(
        task_id="task1",
        command="/opt/spark/bin/spark-submit /dataops/spark_example.py",
        conn_timeout=300, cmd_timeout=300,
        ssh_conn_id='spark_ssh_conn')
```

## Run and check
- Unpause `spark_submit_dag`. The output of `df.show(50)` is in the log of `task1`.
- The schedule is every 5 minutes. Pause the DAG when you are done.
