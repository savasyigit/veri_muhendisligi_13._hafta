# Airflow Email Notification

In Airflow 3 `EmailOperator` is in the SMTP provider and the SMTP settings are read from an Airflow connection, not from `AIRFLOW__SMTP__*` environment variables.

### Step 1: Create App Password for Gmail

Go to this [URL](https://security.google.com/settings/security/apppasswords) and create a new app password.

![app_password](images/04_app_password.png)

Copy your app password.

![app_generate_password](images/05_app_generate_password.png)

### Step 2: Create the SMTP connection
- Airflow UI: **Admin -> Connections -> Add Connection**
```text
Connection ID : smtp_default
Connection Type: SMTP
Host: smtp.gmail.com
Login: <your_gmail_address>
Password: <16_DIGIT_APP_PASSWORD(app password)>
Port: 587
From email: <your_gmail_address>
Disable SSL: checked   (port 587 starts plain and switches to TLS with STARTTLS)
```
- The same connection as extra JSON, if the form does not show the last two fields:
```json
{"from_email": "<your_gmail_address>", "disable_ssl": true}
```

### Step 3: Create **`dags/10_send_email_dag.py`**
- Write a real address to the `to` parameter.
```python
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.smtp.operators.smtp import EmailOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 10, 11),
}

with DAG(dag_id="airflow_email_notification", schedule="@once", default_args=default_args, catchup=False) as dag:

    echo_1 = BashOperator(
        task_id='echo_1',
        bash_command="echo 'Sending email!'"
    )

    sending_email = EmailOperator(
        task_id='sending_email',
        conn_id='smtp_default',
        to='<any email address>',
        subject='Airflow Alert!!!',
        html_content="""<h1>Testing Email using Airflow 3</h1>""",
    )

    echo_2 = BashOperator(
        task_id='echo_2',
        bash_command="echo 'Email sent.'"
    )

    echo_1 >> sending_email >> echo_2
```

Go to [Airflow UI](http://localhost:8080), unpause `airflow_email_notification`. Schedule is `@once`.

### Step 4: Check Mailbox

![email](images/08_email.png)
