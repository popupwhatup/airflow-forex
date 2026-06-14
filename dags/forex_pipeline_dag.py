from airflow.sdk import dag, task
from airflow.providers.standard.sensors.filesystem import FileSensor 
from datetime import datetime

@dag(
    schedule='@daily',
    start_date=datetime(2026, 6, 1),
    catchup=False
)

def forex_pipeline():

    @task
    def generate_trade(data_interval_start, **context):
        import random
        instruments = ['EURUSD', 'XAUUSD', 'GBPUSD', 'USDJPY', 'AUDUSD']
        directions = ['BUY', 'SELL']
        trade = {
            'instrument': random.choice(instruments),
            'direction': random.choice(directions),
            'profit': round(random.uniform(-500, 1500), 2),
            'trade_date': data_interval_start
        }

        print(f"Generated trade : {trade}")
        return trade
    
    @task
    def insert_to_db(trade):
        import psycopg2
        conn = psycopg2.connect(
            host='host.docker.internal',
            port=5432,
            database='forexdb',
            user='forex',
            password='forex1234'
        )
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO trades (instrument, direction, profit, trade_date)
            VALUES (%s, %s, %s, %s)
        """, (trade['instrument'], trade['direction'], trade['profit'], trade['trade_date']))

        conn.commit()

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/forex_ready.txt',
        poke_interval=10,
    )

    trade = generate_trade()
    wait_for_file >> trade
    insert_to_db(trade)

forex_pipeline()