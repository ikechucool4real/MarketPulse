from create_kafka_topic import create_kafka_topic
from configure_logging import configure_logging
from producer import produce_events
from dotenv import load_dotenv
from create_database_tables import create_database_table
from consumer import consume_events
from transform_raw_to_clean import transform_raw_to_clean
from config import url, querystring, producer_config, topic_config, topic_name, db_tables, consumer_config


def main():
    # Load environment variables before anything else, so secrets and credentials are available
    load_dotenv()

    # Setup logging for the entire script; ensures consistent logging format and level
    configure_logging()

    # Create the Kafka topic if it doesn't exist.  
    # Ensures that the producer can write messages without errors.
    create_kafka_topic(producer_config, topic_config, topic_name)

    # Start producing events to Kafka. This is a blocking loop in your current producer implementation.
    # For real pipelines, you may want to run this in a separate process or thread.
    produce_events(url, querystring, producer_config, topic_name)

    # Create database tables if they don't exist.  
    # Needed before any consumers write data into Postgres.
    create_database_table(db_tables)

    # Start consuming events from Kafka into raw tables in Postgres.  
    # Again, currently a blocking operation; may need concurrency in production.
    consume_events(consumer_config, topic_name, db_tables)

    # Transform raw data into clean snapshot and time-series tables.
    transform_raw_to_clean(db_tables)

if __name__ =="__main__":
    main()

