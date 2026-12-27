from datetime import timedelta
import pendulum
from airflow.operators.bash import BashOperator
from airflow.models.dag import DAG


default_arguments = {
    'owner': 'Tunde Rahman',
    'depends_on_past': False,          # DAG does not depend on past runs
    'start_date': pendulum.datetime(2025, 8, 13, tz="UTC"),  # Fixed date to avoid scheduling quirks
    'retries': 3,                      # Retry 3 times on failure
    'retry_delay': timedelta(minutes=5),  # Wait 5 minutes between retries
    'catchup': False,                  # Do not backfill past runs
    'email_on_retry': False            # Do not email on retry
}

with DAG(
    dag_id="test_dag",
    default_args=default_arguments,
):
    op = BashOperator(task_id="hello_world", bash_command="echo Hello World!")
    print(op.retries)  # 2
