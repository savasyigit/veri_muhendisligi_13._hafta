## Prepare DB
```commandline
docker compose exec postgres psql -U airflow

create database traindb;
\c traindb;
create user train with encrypted password 'Ankara06';
GRANT ALL PRIVILEGES ON DATABASE traindb TO train;
GRANT ALL PRIVILEGES ON SCHEMA public TO train;
\q
```

## Create a connection
- Airflow UI: **Admin -> Connections -> Add Connection**
```text
Connection ID : postgresql_conn
Connection Type: Postgres
Description: Connection for docker-compose postgresql db container. postgres service name should be host.
Host: postgres
Login: train
Password: Ankara06
Port: 5432
Database: traindb
```
## Test connection
- Click **Test** on the connection form before saving. The expected message is `Connection successfully tested`.
- The button works because of `AIRFLOW__CORE__TEST_CONNECTION: Enabled` in `docker-compose.yaml`. It is disabled by default.

## dags/04_postgresql_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

start_date = datetime(2025, 10, 11)

POSTGRES_CONN_ID = 'postgresql_conn'

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('sql_operator_dag', default_args=default_args, schedule='@once', catchup=False) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=POSTGRES_CONN_ID,
        sql="""create table if not exists
        public.books(id SERIAL PRIMARY KEY,
        name varchar(255));"""
    )

    insert_books = SQLExecuteQueryOperator(
        task_id="insert_books",
        conn_id=POSTGRES_CONN_ID,
        sql="""insert into public.books(name)
        VALUES ('Great Expectations'), ('Idiot'), ('Father Goriot');"""
    )

    # Fetch all the books; the result is pushed to XCom
    fetch_books = SQLExecuteQueryOperator(
        task_id="fetch_books",
        conn_id=POSTGRES_CONN_ID,
        sql="SELECT * FROM public.books;",
        return_last=True,
    )

    create_table >> insert_books >> fetch_books
```

## See the following from logs
- Unpause `sql_operator_dag`. The schedule is `@once`: it runs one time.
```commandline
 Rows affected: 3
```
- The rows that `fetch_books` returned are in the **XCom** tab of the task.

### From psql shell
```commandline
docker compose exec postgres psql -U train -d traindb

traindb=> select * from books;
 id |        name
----+--------------------
  1 | Great Expectations
  2 | Idiot
  3 | Father Goriot
(3 rows)
```
