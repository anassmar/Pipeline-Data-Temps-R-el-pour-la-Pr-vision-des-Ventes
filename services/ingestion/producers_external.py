import csv
import json
from confluent_kafka import Producer
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]
oil_path = BASE_DIR / "data" / "raw" / "archive" / "oil.csv"
holidays_path = BASE_DIR / "data" / "raw" / "archive" / "holidays_events.csv"

def delivery_report(err, msg):
    if err is not None:
        print(f"Échec d'envoi : {err}")


producer = Producer({'bootstrap.servers': 'localhost:9092'})
def produce_oil(producer , oil_path):
    with open(oil_path , 'r' , encoding = 'utf-8') as f:
        data = csv.DictReader(f)
        for raw in data : 
              key = raw['date'].encode('utf-8')
              raw['dcoilwtico'] = float(raw['dcoilwtico']) if raw['dcoilwtico'] else None    
              data_json = json.dumps(raw).encode('utf-8')
              producer.produce(topic = 'macro-oil' , key = key , value = data_json , callback = delivery_report)
              producer.poll(0)
def produce_holidays(producer , holidays_path) :
    with open(holidays_path, 'r', encoding='utf-8') as f:
        data = csv.DictReader(f)
        for row in data:
            key = row['date'].encode('utf-8')
            row['transferred'] = row['transferred'].lower() == 'true'
            data_json = json.dumps(row).encode('utf-8')
            producer.produce(
                topic='holidays-events',
                key=key,
                value=data_json,
                callback=delivery_report
            )
            producer.poll(0)

if __name__ == "__main__":
    produce_oil(producer, oil_path)
    produce_holidays(producer, holidays_path)
    producer.flush()
    print("Ingestion externe terminée avec succès !")