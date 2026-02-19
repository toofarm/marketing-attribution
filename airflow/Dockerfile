ARG AIRFLOW_VERSION=3.1.7
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION

ADD requirements.txt .
RUN pip install --no-cache-dir \
    -r requirements.txt \
    apache-airflow==${AIRFLOW_VERSION}
