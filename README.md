# MarketPulse Project Summary

**MarketPulse** is a real-time stock market data pipeline that leverages **Kafka**, **PostgreSQL** and **Pandas** to collect, store, and process financial data for analytics.

---

## Purpose

The pipeline is designed to:

- Continuously fetch stock market data from external APIs.
- Stream data through Kafka topics for durability and scalability.
- Persist raw data in PostgreSQL JSONB tables.
- Transform raw events into structured clean snapshot and time-series tables.

---

## Key Features

- **Real-time ingestion** via Kafka producers.
- **Reliable message consumption** with Kafka consumers.
- **Raw and clean data storage** in PostgreSQL.
- **Data transformation** using Pandas `json_normalize`.
- **Environment-based configuration** using `.env` and `config.py`.

---


### Components

1. **Producer**
   - Periodically fetches stock market data from an external API.
   - Pushes data to a Kafka topic using `json`-encoded messages.

2. **Kafka**
   - Acts as a buffer and message broker.
   - Ensures reliable, durable streaming of raw events.

3. **Consumer**
   - Polls Kafka topics for new messages.
   - Inserts raw JSON payloads into PostgreSQL raw tables.

4. **PostgreSQL**
   - Stores raw events in `raw_stock` table (JSONB format).
   - Clean tables (`clean_stock_snapshot` and `clean_stock_time_series`) hold normalized and structured data.

5. **Data Transformation**
   - Uses `pandas.json_normalize` to flatten nested JSON structures.
   - Populates snapshot and time-series tables from raw payloads.

---

### Data Flow Summary


---

## Tech Stack

- **Python 3.10+**
- **Pandas** 
- **Kafka (Confluent CP) KRaft mode**
- **PostgreSQL 15+**
- **Docker & Docker Compose** 

---

## Target Users

- Data engineers building streaming pipelines
- Financial analysts needing structured market data
- Teams requiring reproducible, automated ETL workflows