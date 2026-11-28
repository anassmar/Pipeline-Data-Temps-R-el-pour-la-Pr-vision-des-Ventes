# Kafka Topic Contracts

Interface between the ingestion layer (Kafka producers) and the ETL layer (Spark).


## Connection

| Where your code runs | bootstrap.servers |
| --- | --- |
| Host machine (local Python script) | `localhost:9092` |
| Docker container on network `bigdata-net` (e.g. Spark) | `kafka:29092` |

Kafka UI: http://localhost:8080

## Conventions

- Message **value**: JSON, UTF-8.
- Message **key**: UTF-8 string (see each topic below).
- Kafka delivers key and value as binary. In Spark, `CAST(value AS STRING)` first, then parse with `from_json` and an explicit schema.
- A fresh clone starts with **empty topics**. Run the producers to fill them (see "Filling the topics").

## Overview

| Topic | Partitions | Key | Messages | Producer |
| --- | --- | --- | --- | --- |
| `ventes-raw` | 6 | `store_nbr\|family` | 2,000 | `services/ingestion/producer_sales.py` |
| `macro-oil` | 1 | `date` | 1,218 | `services/ingestion/producers_external.py` |
| `holidays-events` | 1 | `date` | 350 | `services/ingestion/producers_external.py` |
| `weather-daily` | 3 | `city` | 908 | `services/ingestion/producer_weather.py` |

---

## ventes-raw

- Partitions: 6
- Key: composite `store_nbr|family` (UTF-8 string), e.g. `"1|BEVERAGES"`. All sales of one store/family pair land in the same partition, in chronological order.
- Produced by: `services/ingestion/producer_sales.py`
- Expected volume: 2,000 messages (from `data/sample/sample_favorita.csv`)

| Field | Type | Notes |
| --- | --- | --- |
| id | integer | row identifier from the original dataset |
| date | string | `"YYYY-MM-DD"` |
| store_nbr | integer | store identifier; join to `stores.csv` for city/state |
| family | string | product family name |
| sales | double | unit sales |
| onpromotion | integer | number of items of that family on promotion |

Example value:

```json
{"id": 3000888, "date": "2017-01-01", "store_nbr": 1, "family": "AUTOMOTIVE", "sales": 0.0, "onpromotion": 0}
```

---

## macro-oil

- Partitions: 1
- Key: `date` (UTF-8 string), e.g. `"2017-01-02"`
- Produced by: `services/ingestion/producers_external.py`
- Expected volume: 1,218 messages (all rows of `oil.csv`)

| Field | Type | Notes |
| --- | --- | --- |
| date | string | `"YYYY-MM-DD"` |
| dcoilwtico | double / null | daily WTI crude oil price; `null` when missing (weekends and holidays have no price) |

Example value:

```json
{"date": "2017-01-02", "dcoilwtico": null}
```

---

## holidays-events

- Partitions: 1
- Key: `date` (UTF-8 string), e.g. `"2017-01-01"`. **Not unique**: several holidays or events can fall on the same date.
- Produced by: `services/ingestion/producers_external.py`
- Expected volume: 350 messages (all rows of `holidays_events.csv`)

| Field | Type | Notes |
| --- | --- | --- |
| date | string | `"YYYY-MM-DD"` |
| type | string | holiday/event category (e.g. `Holiday`) |
| locale | string | `National`, `Regional` or `Local` |
| locale_name | string | country, state or city the holiday applies to |
| description | string | event label |
| transferred | boolean | `true` if the holiday was moved to another date, else `false` |

Example value:

```json
{"date": "2017-01-01", "type": "Holiday", "locale": "National", "locale_name": "Ecuador", "description": "Primer dia del ano", "transferred": false}
```

---

## weather-daily

- Partitions: 3
- Key: city name (UTF-8 string), e.g. `"Quito"`. All days of one city land in the same partition.
- Produced by: `services/ingestion/producer_weather.py`
- Source: Open-Meteo Historical Weather API (no API key needed)
- Coverage: 4 cities (Quito, Guayaquil, Cuenca, Santo Domingo), 2017-01-01 to 2017-08-15 (227 days)
- Expected volume: 908 messages (4 cities x 227 days)

| Field | Type | Notes |
| --- | --- | --- |
| date | string | `"YYYY-MM-DD"` |
| city | string | one of the 4 cities above |
| temperature | double | daily mean temperature, °C |
| precipitation | double | daily precipitation sum, mm |

Example value:

```json
{"date": "2017-01-01", "city": "Quito", "temperature": 14.2, "precipitation": 0.0}
```

---

## Not in Kafka: stores.csv

`stores.csv` (`store_nbr`, `city`, `state`, `type`, `cluster`) is a small static reference table with 54 stores. It is **not** sent to a topic. Load it directly in the ETL step (it sits next to `oil.csv` in the raw data folder).

## Joining the topics

- `ventes-raw` + `stores.csv`: join on `store_nbr` to get `city` and `state`.
- `ventes-raw` + `weather-daily`: join on `city` (via `stores.csv`) and `date`. Weather only exists for 4 cities and up to 2017-08-15, so use a **left join** and expect nulls elsewhere.
- `ventes-raw` + `macro-oil`: join on `date`. Expect nulls on weekends and holidays (fill forward if needed).
- `ventes-raw` + `holidays-events`: join on `date`. Keep `locale` and `transferred` in mind: a transferred holiday is not an actual day off.

## Filling the topics

From the project root, after `docker compose up -d`:

```bash
pip install -r requirements.txt
python3 services/ingestion/producers_external.py   # macro-oil + holidays-events
python3 services/ingestion/producer_weather.py     # weather-daily
python3 services/ingestion/producer_sales.py       # ventes-raw
```

Running a producer a second time **appends the same messages again**, so counts will double.