FROM apache/airflow:2.6.0-python3.11

ENV AIRFLOW_VERSION=2.6.0
ENV PYTHON_VERSION=3.11
ENV CONSTRAINT_URL=https://raw.githubusercontent.com/apache/airflow/constraints-2.6.0/constraints-3.11.txt


USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-amazon \
    boto3 \
    pendulum \
    -c https://raw.githubusercontent.com/apache/airflow/constraints-2.6.0/constraints-3.11.txt
