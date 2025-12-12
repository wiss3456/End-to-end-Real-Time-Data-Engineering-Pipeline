#!/bin/bash
set -e

if [ -e "/opt/airflow/requirements.txt" ]; then
  $(command python) pip install --upgrade pip
  $(command -v pip) install --user -r requirements.txt
fi

if [ ! -f "/opt/airflow/airflow.db" ]; then
  airflow db init && \
  airflow users create \
    --username Admin \
    --firstname admin \
    --lastname admin \
    --role Admin \
    --email admin@example.com \
    --password wissal
fi

$(command -v airflow) db upgrade

exec airflow webserver