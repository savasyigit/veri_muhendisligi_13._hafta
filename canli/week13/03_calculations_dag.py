from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


start_date = datetime(2026, 11, 30)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

def toplama(x: int=5, y: int=8) -> int:
    """
    Sums 2 integer and returns integer
    """
    print(f"Toplam: {x + y}")
    return x + y


with DAG('calculations', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    t1 = PythonOperator(task_id='add', python_callable=toplama)