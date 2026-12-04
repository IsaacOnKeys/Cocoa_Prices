FROM apache/airflow:3.4.0-python3.11@sha256:be92e15d57c5be726fc39a91cd09cce8f7488483b67979e0fb74c1a2c7cfb4e2

COPY airflow/requirements.txt /requirements.txt
COPY airflow/constraints-python311.txt /constraints-python311.txt
RUN python -m pip install --no-cache-dir -r /requirements.txt -c /constraints-python311.txt \
    && python -m pip check
