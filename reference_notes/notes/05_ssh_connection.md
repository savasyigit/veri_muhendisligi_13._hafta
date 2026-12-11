## SSH connection from Airflow to spark_client
- The `spark_client` container starts an SSH server and creates the `ssh_train` user (see the `command` of the `spark_client` service in `docker-compose.yaml`).
- With LocalExecutor the tasks run in the `airflow-scheduler` container, so the SSH session is opened from `airflow-scheduler` to `spark_client`.

## Airflow SSH Connection
- Airflow UI: **Admin -> Connections -> Add Connection**
```text
Connection ID : spark_ssh_conn
Connection Type: SSH
Host: spark_client
Username: ssh_train
Password: Ankara06
Port: 22
Extra Fields JSON: {"no_host_key_check": true}
```
- `no_host_key_check`: the SSH provider verifies the host key of the server by default and fails with `Server 'spark_client' not found in known_hosts`. The `spark_client` container creates a new host key every time it is recreated, so the check is turned off here. Do not do this for a real server: give its public key in the `host_key` extra field instead.
- Click **Test**. The expected message is `Connection successfully tested`.

---

## dags/05_ssh_test_dag.py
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

with DAG('ssh_hook_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = SSHOperator(
        task_id="hello_task",
        command="echo 'Hello!!! Airflow did this via SSH.' > /tmp/airflow.log",
        ssh_conn_id='spark_ssh_conn')

    t2 = SSHOperator(
        task_id='download_file',
        command="curl -o /tmp/Advertising.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/Advertising.csv",
        ssh_conn_id='spark_ssh_conn')

    t3 = SSHOperator(
        task_id='cp_file',
        command="mkdir -p /home/ssh_train/airflow_example; cp /tmp/Advertising.csv /home/ssh_train/airflow_example",
        ssh_conn_id='spark_ssh_conn')

    t1 >> t2 >> t3
```

## Check the results in spark_client
```commandline
docker exec spark_client cat /tmp/airflow.log
Hello!!! Airflow did this via SSH.

docker exec spark_client ls /home/ssh_train/airflow_example
Advertising.csv
```
- The schedule is every 5 minutes. Pause the DAG when you are done.
