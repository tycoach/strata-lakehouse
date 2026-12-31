# The one image every pipeline job runs in: libraries built in, no root.
ARG SPARK_IMAGE=spark:4.1.4-scala2.13-java17-python3-ubuntu

# Stage 1: download the libraries once, at build time.
# These versions move together. After changing one, empty jars.sha256 and lock again.
FROM ${SPARK_IMAGE} AS resolve
USER root
COPY jars.sha256 /tmp/jars.lock
RUN touch /tmp/noop.py && /opt/spark/bin/spark-submit --master local[1] \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages io.delta:delta-spark_4.1_2.13:4.5.0,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,org.apache.hadoop:hadoop-aws:3.4.2,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 \
      /tmp/noop.py
# Once the lock file has content, any added, missing or altered library stops the build.
RUN cd /tmp/ivy/jars && sha256sum *.jar > /tmp/jars.actual \
    && if [ -s /tmp/jars.lock ]; then diff /tmp/jars.lock /tmp/jars.actual; fi

# Stage 2: the runtime image. Libraries are owned by root, so a job cannot alter them.
FROM ${SPARK_IMAGE}
USER root
COPY --from=resolve /tmp/ivy/jars/ /opt/strata/jars/
# Native libraries are unpacked now, so nothing has to run from /tmp later.
COPY unpack-natives.py /tmp/unpack-natives.py
RUN python3 -I /tmp/unpack-natives.py /opt/spark/jars /opt/strata/native && rm /tmp/unpack-natives.py
RUN chmod -R a+rX,go-w /opt/strata
USER spark
