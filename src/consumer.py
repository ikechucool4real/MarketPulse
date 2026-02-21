import json
import logging
import os
import pandas as pd
from confluent_kafka import Consumer


def consume_events(
    consumer_config,
    topic_name, 
    db_tables
):
    consumer = None
    try:
        db_uri = (
            f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:"
            f"{os.getenv('POSTGRES_PASSWORD')}@"
            f"{os.getenv('POSTGRES_HOST')}:5432/"
            f"{os.getenv('POSTGRES_DB')}"
        )
        raw_stock = db_tables["bronze_stock"]

        consumer = Consumer(consumer_config)
        consumer.subscribe([topic_name])
        
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logging.error(f"Consumer error: {msg.error()}")
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))

                df = pd.DataFrame([{
                    "request_id": event["request_id"],
                    "status": event["status"],
                    "payload": json.dumps(event)  
                }])
                
                df.to_sql(
                    name=raw_stock,
                    con=db_uri,
                    if_exists="append",
                    index=False,
                    method="multi"
                )

            except Exception as e:
                logging.error(f"Failed to decode or write message: {e}")
                continue

    except KeyboardInterrupt:
        logging.info(f"Consumer Interrupted by user")
        raise

    finally:
        if consumer:
            consumer.close()
            logging.info("Consumer closed")

