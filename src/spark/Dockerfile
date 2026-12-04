FROM python:3.12-slim
# Java dibutuhkan Spark. Paket konektor Kafka diunduh sekali saat build agar saat dijalankan tidak butuh internet.
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV SPARK_KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
RUN pip install --no-cache-dir pyspark==3.5.1 psycopg2-binary==2.9.10
# Isi cache Ivy dengan konektor Kafka (build butuh internet, run tidak).
# Java tidak membaca HTTPS_PROXY; bila Docker menyuntikkan proxy (mis. jaringan kampus), ubah menjadi opsi JVM. Tanpa proxy, langkah ini tidak berpengaruh.
RUN if [ -n "$HTTPS_PROXY" ]; then \
      H=$(echo "$HTTPS_PROXY" | sed -E 's#^[a-z]+://([^:/]+).*#\1#'); P=$(echo "$HTTPS_PROXY" | sed -E 's#^.*:([0-9]+)/?$#\1#'); \
      export JAVA_TOOL_OPTIONS="-Dhttp.proxyHost=$H -Dhttp.proxyPort=$P -Dhttps.proxyHost=$H -Dhttps.proxyPort=$P"; \
    fi; \
    python -c "from pyspark.sql import SparkSession; \
s=SparkSession.builder.master('local[1]').config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1').getOrCreate(); s.stop()"
ENV PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --master local[2] --conf spark.driver.memory=1g pyspark-shell"
WORKDIR /app
COPY src/spark/stream_job.py /app/stream_job.py
CMD ["python", "-u", "/app/stream_job.py"]
