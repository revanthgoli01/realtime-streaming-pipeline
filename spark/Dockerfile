FROM bitnami/spark:latest

USER root
RUN pip install redis

COPY streaming_job.py /app/streaming_job.py

CMD ["/opt/bitnami/spark/bin/spark-submit", "/app/streaming_job.py"]
