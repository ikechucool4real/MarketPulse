from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException
import logging

def create_kafka_topic(
    producer_config,
    topic_config,
    topic_name
):

    try:   
        admin = AdminClient(producer_config)

        new_topic = [
            NewTopic(
                topic = topic_name,
                num_partitions = topic_config['num_partitions'],
                replication_factor = topic_config['replication_factor']
            )
        ]

        topic_object = admin.create_topics(new_topic)

        for topic, obj in topic_object.items():
            obj.result()
            logging.info(f"Topic {topic} created successfully")
            
    except KafkaException as e:
            if e.args[0].code() == KafkaException.TOPIC_ALREADY_EXISTS:
                logging.info(f"Topic '{topic}' already exists")
            else:
                logging.error(f"Failed to create topic '{topic}': {e}")
                raise

