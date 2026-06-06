# Custom Airflow image with project dependencies
FROM apache/airflow:2.9.3

# Installing project dependencies as airflow user
RUN pip install --no-cache-dir \
    yfinance==1.4.1 \
    psycopg2-binary==2.9.9