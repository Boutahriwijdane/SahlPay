FROM apache/spark:3.5.3-python3

USER root

RUN pip3 install --no-cache-dir \
    jupyterlab==4.2.5 \
    kafka-python==2.0.2 \
    matplotlib==3.7.5 \
    networkx==3.1

ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PATH=/opt/spark/bin:/opt/spark/sbin:$PATH

RUN mkdir -p /opt/project /tmp/spark-events \
    && chmod -R 777 /opt/project /tmp/spark-events

WORKDIR /opt/project
