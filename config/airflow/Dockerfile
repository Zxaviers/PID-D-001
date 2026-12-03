FROM apache/airflow:2.10.2
# Pustaka yang dipakai DAG dan modul ETL (src/etl). Build butuh internet, run tidak.
RUN pip install --no-cache-dir pandas numpy pymongo psycopg2-binary pymysql
