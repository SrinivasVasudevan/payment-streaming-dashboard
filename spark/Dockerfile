FROM apache/spark:3.5.7-python3

USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

USER spark
WORKDIR /opt/spark-app