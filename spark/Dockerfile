FROM apache/spark:3.5.3-python3
USER root
RUN pip install --no-cache-dir "elasticsearch>=8.15,<9"
RUN mkdir -p /home/spark/.ivy2 /tmp/checkpoints && chown -R spark /home/spark /tmp/checkpoints
USER spark
WORKDIR /opt/spark/work-dir
COPY agregats.py .
# Le connecteur Kafka est téléchargé depuis Maven Central au premier lancement
CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--conf", "spark.jars.ivy=/home/spark/.ivy2", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "agregats.py"]
