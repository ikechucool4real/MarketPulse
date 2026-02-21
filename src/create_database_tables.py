import logging
import os
from sqlalchemy import create_engine, text


def create_database_table(db_tables):
    try:
        raw_stock = db_tables["bronze_stock"]
        clean_stock_snapshot = db_tables["silver_stock_snapshot"]
        clean_stock_time_series = db_tables["silver_stock_time_series"]


        queries = {
            raw_stock: f"""
                CREATE TABLE IF NOT EXISTS {raw_stock} (
                    id BIGSERIAL PRIMARY KEY,
                    request_id UUID NOT NULL,
                    status TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,

            clean_stock_snapshot: f"""
                CREATE TABLE IF NOT EXISTS {clean_stock_snapshot} (
                    request_id UUID PRIMARY KEY,
                    status TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    type TEXT NOT NULL,
                    price NUMERIC(12,4),
                    previous_close NUMERIC(12,4),
                    change NUMERIC(12,4),
                    change_percent NUMERIC(10,6),
                    pre_or_post_market NUMERIC(12,4),
                    pre_or_post_market_change NUMERIC(12,4),
                    pre_or_post_market_change_percent NUMERIC(10,6),
                    last_update_utc TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,

            clean_stock_time_series: f"""
                CREATE TABLE IF NOT EXISTS {clean_stock_time_series} (
                    id BIGSERIAL PRIMARY KEY,
                    stock_snapshot_id UUID REFERENCES {clean_stock_snapshot}(request_id) ON DELETE CASCADE,
                    ts TIMESTAMP NOT NULL,
                    price NUMERIC(12,4),
                    change NUMERIC(12,4),
                    change_percent NUMERIC(10,6),
                    volume BIGINT,
                    UNIQUE (stock_snapshot_id, ts)
                );
            """,

            f"idx_{clean_stock_time_series}": f"""
                CREATE INDEX IF NOT EXISTS idx_{clean_stock_time_series}
                ON {clean_stock_time_series}(ts);
            """
        }
        
        engine = create_engine(
            f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:"
            f"{os.getenv('POSTGRES_PASSWORD')}@"
            f"{os.getenv('POSTGRES_HOST')}:5432/"
            f"{os.getenv('POSTGRES_DB')}"
        )
        
        with engine.begin() as conn:
            for table_name, query in queries.items():
                    conn.execute(text(query))
                    logging.info(f"Table {table_name} created successfully") 
            
    except Exception as e:
        logging.error(f"Failed to create database table: {e}")
        raise
