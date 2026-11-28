import json
import csv
import time
from pathlib import Path
from confluent_kafka import Producer

BASE_DIR = Path(__file__).resolve().parents[2]
sales_path = BASE_DIR / "data" / "sample" / "sample_favorita.csv"
producer = Producer({'bootstrap.servers': 'localhost:9092'})

def delivery_report(err, msg):
    if err is not None:
        print(f"Échec d'envoi : {err}")

def producer_sales(producer , sales_path):
    with open(sales_path , 'r' , encoding = 'utf-8') as f :
         data = csv.DictReader(f)
         for raw in data : 
             raw['id'] = int(raw['id'])
             raw['store_nbr'] = int(raw['store_nbr'])
             raw['onpromotion'] = int(raw['onpromotion'])
             raw['sales'] = float(raw['sales'])
             key = f"{raw['store_nbr']}|{raw['family']}".encode('utf-8')
             data_json = json.dumps(raw).encode('utf-8')
             producer.produce(topic = 'ventes-raw' , key = key , value = data_json , callback = delivery_report)
             producer.poll(0)
             print(f"transaction nbr {raw['id']} , Key {key} , sales {raw['sales']} ")
             time.sleep(0.2)

if __name__ == "__main__":
    producer_sales(producer , sales_path)
    producer.flush()
    print("Ingestion externe terminée avec succès !")