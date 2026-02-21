import logging
import os
import pandas as pd
from sqlalchemy import create_engine

def transform_raw_to_clean(db_tables):
    try:
        raw_stock = db_tables["bronze_stock"]
        clean_snapshot = db_tables["silver_stock_snapshot"]
        clean_time_series = db_tables["silver_stock_time_series"]
        

        engine = create_engine(
            f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:"
            f"{os.getenv('POSTGRES_PASSWORD')}@"
            f"{os.getenv('POSTGRES_HOST')}:5432/"
            f"{os.getenv('POSTGRES_DB')}"
        )

        raw_query = f"""
            SELECT id, payload, created_at FROM {raw_stock}
        """

        with engine.begin() as conn:
            raw_df = pd.read_sql(raw_query, conn)

            if raw_df.empty:
                logging.info(f"No data found in {raw_stock}")
                return

            norm_raw_df = pd.json_normalize(raw_df['payload'], sep='_')
            snapshot_df = pd.DataFrame({
                'request_id': norm_raw_df['request_id'],
                'status': norm_raw_df['status'],
                'symbol': norm_raw_df['data_symbol'],
                'type': norm_raw_df['data_type'],
                'price': norm_raw_df['data_price'],
                'previous_close': norm_raw_df['data_previous_close'],
                'change': norm_raw_df['data_change'],
                'change_percent': norm_raw_df['data_change_percent'],
                'pre_or_post_market': norm_raw_df['data_pre_or_post_market'],
                'pre_or_post_market_change': norm_raw_df['data_pre_or_post_market_change'],
                'pre_or_post_market_change_percent': norm_raw_df['data_pre_or_post_market_change_percent'],
                'last_update_utc': norm_raw_df['data_last_update_utc'],
                'created_at': raw_df['created_at']
            }).drop_duplicates()

            snapshot_df.to_sql(clean_snapshot, conn, if_exists="append", index=False, method="multi")
            logging.info(f"Transformed and loaded into table {clean_snapshot} ")

            ts_records = []
            for payload in raw_df['payload']:
                request_id = payload['request_id']
                ts_dict = payload['data'].get('time_series', {})
                for ts, values in ts_dict.items():
                    ts_records.append({
                        'stock_snapshot_id': request_id,
                        'ts': ts,
                        'price': values.get('price'),
                        'change': values.get('change'),
                        'change_percent': values.get('change_percent'),
                        'volume': values.get('volume')
                    })
            time_series_df = pd.DataFrame(ts_records).drop_duplicates()


            time_series_df.to_sql(clean_time_series, conn, if_exists="append", index=False, method="multi")
            logging.info(f"Transformed and loaded into table {clean_time_series} ")


    except Exception as e:
        logging.error(f"Failed to transform raw data to clean data: {e}")
        raise