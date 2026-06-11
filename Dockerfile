FROM python:3.10-bullseye

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl unzip rsync openjdk-11-jdk build-essential ssh bash \
    && rm -rf /var/lib/apt/lists/*

ENV SPARK_VERSION=3.5.1
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:/opt/spark/bin:/opt/spark/sbin
ENV PYSPARK_PYTHON=python3

WORKDIR /opt/spark

RUN mkdir -p /opt/spark && \
    curl -fL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    -o /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt/spark --strip-components=1 && \
    rm /tmp/spark.tgz

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY conf/spark-env.sh /opt/spark/conf/spark-env.sh

RUN chmod +x /opt/spark/bin/* && chmod +x /opt/spark/sbin/*

COPY requirements.txt /opt/spark/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/spark/requirements.txt

RUN mkdir -p /opt/spark/jars && \
    curl -fL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -fL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -fL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar \
      -o /opt/spark/jars/kafka-clients-3.5.1.jar && \
    curl -fL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar \
      -o /opt/spark/jars/commons-pool2-2.12.0.jar && \
    curl -fL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar \
      -o /opt/spark/jars/postgresql-42.6.0.jar

COPY entrypoint.sh /opt/spark/entrypoint.sh
RUN sed -i 's/\r$//' /opt/spark/entrypoint.sh && chmod +x /opt/spark/entrypoint.sh

ENTRYPOINT ["/opt/spark/entrypoint.sh"]
