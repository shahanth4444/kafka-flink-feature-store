FROM flink:1.17-scala_2.12-java11

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-dev \
        wget \
        curl \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir apache-flink==1.17.2 confluent-kafka==2.3.0

RUN wget -q -O /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.17.jar \
        "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.17/flink-sql-connector-kafka-3.0.2-1.17.jar"

ENV PYFLINK_CLIENT_EXECUTABLE=python3

WORKDIR /opt/flink/job
COPY feature_engineering_job.py .
COPY entrypoint.sh /opt/flink/job/entrypoint.sh
RUN chmod +x /opt/flink/job/entrypoint.sh
