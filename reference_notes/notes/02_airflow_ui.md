## Open UI
http://localhost:8080
user: airflow
password: airflow

## Unpause my_dag and manually trigger
- Dags page: the toggle next to `my_dag` unpauses it. Because of `schedule='@daily'` and `catchup=False` one run starts right away.
- Open `my_dag` and click **Trigger** (top right) for a manual run.
- Graph view: click a run in the grid on the left, then select **Graph**.
- Task logs: click a task (for example `check_file_exists`), then the **Logs** tab.
