# tous les services spark utilisent les memes versions de python et de spark
FROM apache/spark:3.5.7-python3
USER root
RUN pip3 install --no-cache-dir numpy==1.24.4 pandas==2.0.3 matplotlib==3.7.5 \
    jupyterlab==4.2.5 nbconvert==7.16.6 kafka-python==2.3.3 requests==2.32.4 \
    hdfs==2.7.3 \
 && mkdir -p /home/spark /home/jovyan/work /opt/spark/ivy \
 && chown -R spark:spark /home/spark /home/jovyan /opt/spark/ivy
ENV HOME=/home/spark LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
# le connecteur kafka est telecharge au build et partage par le driver et les executors
RUN mkdir -p /opt/spark/conf \
 && printf '%s\n' \
    'spark.jars.ivy /opt/spark/ivy' \
    'spark.jars.packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7' \
    'spark.sql.session.timeZone UTC' \
    'spark.ui.showConsoleProgress false' \
    >> /opt/spark/conf/spark-defaults.conf
USER spark
RUN python3 -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').getOrCreate().stop()"
WORKDIR /home/jovyan/work
