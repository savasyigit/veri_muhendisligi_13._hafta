## DAG file
- dags/09_branch_python_dag.py
- `BranchPythonOperator` runs a python function and the function returns the `task_id` (or a list of task ids) to follow. The other downstream tasks are skipped.

### What is different from Airflow 2
| Airflow 2 | Airflow 3 |
|:---|:---|
| `airflow.operators.dummy.DummyOperator` | `airflow.providers.standard.operators.empty.EmptyOperator` |
| `airflow.operators.python.BranchPythonOperator` | `airflow.providers.standard.operators.python.BranchPythonOperator` |
| `trigger_rule='none_failed_or_skipped'` | `trigger_rule='none_failed_min_one_success'` |

```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'train',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}


def check_hour():
    hour = datetime.now().hour
    print(f"hour: {hour}")
    if (hour % 2) == 0:
        return 'even_hour'
    elif (hour % 2) == 1:
        return 'odd_hour'
    else:
        return ['none_hour']


with DAG('09_branch_python_dag', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:
    start_task = EmptyOperator(task_id='start_task')

    branch_op = BranchPythonOperator(task_id='branch_op', python_callable=check_hour)

    even_hour = EmptyOperator(task_id='even_hour')

    odd_hour = EmptyOperator(task_id='odd_hour')

    none_hour = PythonOperator(task_id='none_hour', python_callable=lambda: print(datetime.now().hour))

    final_task = EmptyOperator(task_id='final_task', trigger_rule='none_failed_min_one_success')

    start_task >> branch_op >> [even_hour, odd_hour, none_hour] >> final_task
```

## Run and check
- Unpause `09_branch_python_dag` and open the Graph view of a run.
- The hour is read in the container, whose clock is UTC. At 19:xx UTC the result is:
```text
start_task  success
branch_op   success
even_hour   skipped
odd_hour    success
none_hour   skipped
final_task  success
```
- `final_task` has two skipped upstream tasks. With the default trigger rule (`all_success`) it would be skipped too. `none_failed_min_one_success` runs it when no upstream task failed and at least one succeeded.
