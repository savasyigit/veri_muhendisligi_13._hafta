## Docker compose
`DockerOperator` starts a container for the task. Airflow itself runs in a container, so it uses the docker daemon of the host through the docker socket. Two settings in `docker-compose.yaml` make this possible:
```yaml
  volumes:
    - /var/run/docker.sock:/var/run/docker.sock
  group_add:
    - "${DOCKER_GID:-0}"
```
- `DOCKER_GID` is the id of the `docker` group of the host. It is in `.env`:
```commandline
grep DOCKER_GID .env || echo "DOCKER_GID=$(getent group docker | cut -d: -f3)" >> .env
docker compose up -d
```
- The docker provider (`apache-airflow-providers-docker`) is already in the `apache/airflow` image.
- Check that the airflow user can use the socket:
```commandline
docker compose exec airflow-scheduler python -c "import docker; print(docker.from_env().version()['Version'])"
```

## Prepare mount dir (host)
```commandline
sudo mkdir /opt/airflow_directory/
sudo chown $USER /opt/airflow_directory/
curl -o /opt/airflow_directory/iris.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/iris.csv
```

## dags/11_docker_operator_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG(dag_id="docker-example", schedule="@once", default_args=default_args, catchup=False) as dag:
    t1 = EmptyOperator(task_id='t1')

    t2 = DockerOperator(
        task_id='t2',
        image='python:3.12-slim',
        mounts=[
            # source is a path on the HOST, because the container is started by the host docker daemon
            Mount(source="/opt/airflow_directory/", target="/tmp/datasets", type="bind"),
        ],
        command='/bin/cat /tmp/datasets/iris.csv',
        network_mode='bridge',
        mem_limit='512m',
        container_name='docker-airflow-example',
        docker_url='unix://var/run/docker.sock',  # the host socket mounted in docker-compose.yaml
        mount_tmp_dir=False,
        auto_remove='success',
    )
    t1 >> t2
```

### What is different from Airflow 2
- `auto_remove=True` is now `auto_remove='success'` (other values: `'never'`, `'force'`).
- `mount_tmp_dir=False`: by default the operator mounts a temporary directory of the Airflow container to the new container. The new container is started by the host daemon, which cannot see that directory.

## Run dag and watch task logs
- Unpause `docker-example`. The log of `t2` is the content of `iris.csv`:
```text
SepalLengthCm,SepalWidthCm,PetalLengthCm,PetalWidthCm,Species
5.1,3.5,1.4,0.2,Iris-setosa
...
```
