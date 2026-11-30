FROM python:3.11-slim-bookworm

# Java is required by Spark (local mode runs the driver JVM inside this container).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONPATH=/opt/dagster/app

# Runtime + dev dependencies (pytest, ruff): the same image runs the pipeline and its tests.
COPY pipeline/requirements.txt pipeline/requirements-dev.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt

# Extra jars dropped next to PySpark's own, so no download happens at runtime:
#  - S3A connector (must match the Hadoop client bundled with PySpark 3.5.x: 3.3.4)
#  - Delta Lake 3.3.x (the Delta line built for Spark 3.5)
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG DELTA_VERSION=3.3.3
RUN SPARK_JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && ls "$SPARK_JARS" | grep -q "hadoop-client-api-${HADOOP_AWS_VERSION}.jar" \
    && MAVEN=https://repo1.maven.org/maven2 \
    && curl -fsSL -o "$SPARK_JARS/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
       "$MAVEN/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
    && curl -fsSL -o "$SPARK_JARS/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
       "$MAVEN/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
    && curl -fsSL -o "$SPARK_JARS/delta-spark_2.12-${DELTA_VERSION}.jar" \
       "$MAVEN/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "$SPARK_JARS/delta-storage-${DELTA_VERSION}.jar" \
       "$MAVEN/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"

# Non-root user for the runtime.
RUN useradd --create-home --uid 1000 dagster \
    && mkdir -p /opt/dagster/dagster_home /opt/dagster/shared /opt/dagster/app \
    && chown -R dagster:dagster /opt/dagster

COPY --chown=dagster:dagster docker/dagster/dagster.yaml docker/dagster/workspace.yaml ${DAGSTER_HOME}/
COPY --chown=dagster:dagster pipeline/ /opt/dagster/app/
# workspace.yaml in the working directory: `dagster job launch -j ...` works without -w.
COPY --chown=dagster:dagster docker/dagster/workspace.yaml /opt/dagster/app/

USER dagster
WORKDIR /opt/dagster/app
