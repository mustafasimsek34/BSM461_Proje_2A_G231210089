FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && python3 -m pip install --no-cache-dir pymongo==4.10.1 \
    && rm -rf /var/lib/apt/lists/*

# Resolve the pinned connectors at build time so new Compose projects can reuse the image.
RUN printf 'pass\n' > /tmp/spark-bagimlilik.py \
    && /opt/spark/bin/spark-submit --master 'local[1]' \
       --conf spark.jars.ivy=/tmp/spark-ivy \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1 \
       /tmp/spark-bagimlilik.py \
    && for jar in /tmp/spark-ivy/jars/*.jar; do \
        name=${jar##*/}; \
        target=/opt/spark/jars/${name#*_}; \
        [ -f "$target" ] || cp "$jar" "$target" || exit 1; \
    done \
    && rm -rf /tmp/spark-ivy /tmp/spark-bagimlilik.py
