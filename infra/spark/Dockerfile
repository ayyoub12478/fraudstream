# Image Spark du cluster : image officielle et bibliothèques requises par PySpark ML.
FROM apache/spark:3.5.1-python3

USER root
RUN pip install --no-cache-dir numpy==1.24.4 pandas==2.0.3 pyarrow==12.0.1
USER spark
