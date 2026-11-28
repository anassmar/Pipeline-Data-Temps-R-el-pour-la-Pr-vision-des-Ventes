import json
import requests
from confluent_kafka import Producer


def delivery_report(err, msg):
    if err is not None:
        print(f"Échec d'envoi : {err}")



city_dict = {"Quito": (-0.1807, -78.4678) , "Guayaquil": (-2.1710, -79.9224) , "Cuenca": (-2.9001, -79.0059) , "Santo Domingo": (-0.2530, -79.1754) }
producer = Producer({'bootstrap.servers': 'localhost:9092'})
url = 'https://archive-api.open-meteo.com/v1/archive'
def api_weather(producer):
    
    for city , (lat , lon) in city_dict.items() :
        key = city.encode("utf-8")
        params = {"latitude" : lat , "longitude" : lon , "start_date" : "2017-01-01" , "end_date" : "2017-08-15" , "daily" : "temperature_2m_mean,precipitation_sum" , "timezone" : "America/Guayaquil" }
        response = requests.get(url , params = params)
        response.raise_for_status()
        daily = response.json()["daily"]
        for date , temp , prep in  zip(daily["time"], daily["temperature_2m_mean"], daily["precipitation_sum"]) :
            payload = {"date" : date ,"city" : city, "temperature" :temp , "precipitation" : prep }
            payload_json = json.dumps(payload).encode('utf-8')
            producer.produce(topic = 'weather-daily' , key = key , value = payload_json , callback = delivery_report)
            producer.poll(0)
if __name__ == "__main__":
    api_weather(producer)
    producer.flush()
    print("Ingestion d'api externe terminée avec succès !")