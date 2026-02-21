url = "https://real-time-finance-data.p.rapidapi.com/stock-time-series"

querystring = {
    "symbol":"AAPL:NASDAQ",
    "period":"MAX",
    "language":"en"
    }

raw_file = "../data/response.json"
kafka_file = "../data/kafka.json"

producer_config = {
    "bootstrap.servers": "localhost:9094",
    "acks": "all",
    "retries": 3,
    "linger.ms": 5,
    "enable.idempotence": True
}

consumer_config = {
    "bootstrap.servers": "localhost:9094",  
    "group.id": "my-consumer-group",
    "auto.offset.reset": "earliest",        
    "enable.auto.commit": True
}

topic_config = {
    "num_partitions": 1,
    "replication_factor": 1
}

topic_name = "stock"

db_tables = {
    "bronze_stock": "raw_stock",
    "silver_stock_snapshot" : "clean_stock_snapshot",
    "silver_stock_time_series" : "clean_stock_time_series"
}
