import json
import requests
import os
import time
import logging
from confluent_kafka import Producer


def delivery_report(err, msg):
    if err is not None:
        logging.error(f"Message delivery failed: {err}")
    else:
        logging.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def produce_events(
    url, 
    querystring,
    producer_config,
    topic_name
):
    producer = None

    try:
        headers = {
            "x-rapidapi-key": os.getenv("API_KEY"),
            "x-rapidapi-host": os.getenv("API_HOST")
        }

        producer = Producer(producer_config)

        while True:
            try:

                response = requests.get(url, headers=headers, params=querystring)
                response.raise_for_status()

                raw_data = response.json()

                producer.produce(
                    topic=topic_name,
                    value=json.dumps(raw_data).encode("utf-8"),
                    callback=delivery_report
                )

                producer.poll(0)
                time.sleep(10)

            except BufferError:
                logging.warning("Producer queue full, polling...")
                producer.poll(1)
            
            except Exception as e:
                logging.error(f"Failed to send data to topic {topic_name}: {e}")
                time.sleep(5)

    except KeyboardInterrupt:
        logging.info(f"Producer Interrupted by user")
        raise

    finally:
        if producer:
            producer.flush()
            logging.info("Producer shutdown complete")


