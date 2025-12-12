from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import json
import time
import logging
from kafka import KafkaProducer
import requests

default_args = {
    'owner': 'airscholar',
    'start_date': datetime(2025, 12, 7, 18, 0)
}

def get_data():
    res = requests.get("https://randomuser.me/api/").json()
    return res['results'][0]

def format_data(res):
    location = res['location']
    data = {
        'first_name': res['name']['first'],
        'last_name': res['name']['last'],
        'gender': res['gender'],
        'address': f"{location['street']['number']} {location['street']['name']}, "
                   f"{location['city']}, {location['state']}, {location['country']}",
        'post_code': location['postcode'],
        'email': res['email'],
        'username': res['login']['username'],
        'dob': res['dob']['date'],
        'registered_date': res['registered']['date'],
        'phone': res['phone'],
        'picture': res['picture']['medium']
    }
    return data

def stream_data():
    producer = KafkaProducer(bootstrap_servers=['broker:29092'], max_block_ms=5000) #Se connecte au broker Kafka sur broker:29092.
    #max_block_ms=5000 : attend max 5 s si Kafka n’est pas prêt.
    curr_time = time.time()

    while True:
        if time.time() > curr_time + 60:  # envoyer pendant 1 minute
            break
        try:
            res = get_data()
            res = format_data(res)
            #Convertit le dictionnaire en JSON et l’envoie dans le topic Kafka users_created
            producer.send('users_created', json.dumps(res).encode('utf-8'))
        except Exception as e:
            logging.error(f"An error occurred: {e}")
            continue

# Création du DAG
with DAG(
    'user_automation',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    streaming_task = PythonOperator(
        task_id='stream_data_from_api',
        python_callable=stream_data
    )
