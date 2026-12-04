# Spark 3.5.x on Java 17 with Python 3 (the host's Java 27 is not supported by Spark 3.5).
# Spark 3.5 matches Dataproc image 2.2, used for the cloud phase.
ARG SPARK_TAG=3.5.10-java17-python3
FROM apache/spark:${SPARK_TAG}

USER root

# Test/analysis dependencies. numpy and networkx are used only in tests as references
# (AGENTS.md rule 1; scipy is needed by nx.pagerank); pandas/pyarrow are used for small result tables.
RUN pip install --no-cache-dir \
        numpy \
        networkx \
        scipy \
        pandas \
        pyarrow \
        pytest \
    # Stable alias for the bundled py4j zip so PYTHONPATH does not depend on its version.
    && ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip | head -n1)" /opt/spark/python/lib/py4j-src.zip \
    # Shared scratch (event logs, checkpoints). A named volume mounted here inherits this ownership.
    && mkdir -p /scratch/spark-events /scratch/checkpoints /tmp/spark-work \
    && chown -R spark:spark /scratch /tmp/spark-work

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYTHONDONTWRITEBYTECODE=1 \
    SPARK_WORKER_DIR=/tmp/spark-work

WORKDIR /app
USER spark
