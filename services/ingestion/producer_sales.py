import json
import csv
import time
from pathlib import Path
from confluent_kafka import Producer

BASE_DIR = Path(__file__).resolve().parents[2]
sales_path = BASE_DIR / "data" / "raw" / "archive" / "train.csv"

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "compression.type": "lz4",
    "linger.ms": 20,
    "batch.size": 65536,
    "queue.buffering.max.messages": 50000,
    "queue.buffering.max.kbytes": 32768,
    "enable.idempotence": True
})

errors = 0
delivered = 0


def delivery_report(err, msg):
    global errors, delivered

    if err is not None:
        errors += 1
        print(f"Échec d'envoi : {err}")
    else:
        delivered += 1


def producer_sales(producer, sales_path):

    count = 0
    start_time = time.perf_counter()

    with open(sales_path, "r", encoding="utf-8") as f:

        data = csv.DictReader(f)

        for raw in data:

            raw["id"] = int(raw["id"])
            raw["store_nbr"] = int(raw["store_nbr"])
            raw["onpromotion"] = int(raw["onpromotion"])
            raw["sales"] = float(raw["sales"])

            key = f"{raw['store_nbr']}|{raw['family']}".encode("utf-8")
            data_json = json.dumps(raw).encode("utf-8")

            while True:
                try:
                    producer.produce(
                        topic="ventes-raw",
                        key=key,
                        value=data_json,
                        callback=delivery_report
                    )
                    break

                except BufferError:
                    producer.poll(0.1)

            producer.poll(0)

            count += 1

            if count % 10000 == 0:

                elapsed = time.perf_counter() - start_time

                print(
                    f"En file : {count:,} | "
                    f"Livrés : {delivered:,} | "
                    f"Débit confirmé : {delivered / elapsed:,.0f} msg/s"
                )

    return count


if __name__ == "__main__":

    start_time = time.perf_counter()

    total = producer_sales(producer, sales_path)

    remaining = producer.flush()

    duration = time.perf_counter() - start_time

    print("\n========== RAPPORT D'INGESTION ==========")
    print(f"Observations lues : {total:,}")
    print(f"Messages livrés   : {delivered:,}")
    print(f"Erreurs           : {errors:,}")
    print(f"Messages restants : {remaining}")
    print(f"Durée totale      : {duration:.2f} secondes")
    print(f"Débit moyen       : {delivered / duration:,.0f} msg/s")

    if errors == 0 and remaining == 0 and delivered == total:
        print("Ingestion terminée avec succès !")
    else:
        raise RuntimeError("Ingestion incomplète")