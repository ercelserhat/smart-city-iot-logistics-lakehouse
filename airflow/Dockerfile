FROM apache/airflow:2.10.4-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/default-java \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN mkdir -p /opt/jars /data_lake && chmod -R 777 /data_lake

ADD --chmod=644 https://jdbc.postgresql.org/download/postgresql-42.7.4.jar /opt/jars/postgresql-42.7.4.jar

USER airflow

RUN pip install --no-cache-dir pyspark==3.5.3