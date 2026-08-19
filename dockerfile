FROM apache/airflow:3.0.0

COPY my-sdk /opt/airflow/my-sdk

RUN pip install -e /opt/airflow/my-sdk "apache-airflow-providers-common-compat>=1.17.0"