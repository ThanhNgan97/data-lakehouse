ARG JAR_SOURCE_IMAGE=custom-airflow:2.9.2
FROM ${JAR_SOURCE_IMAGE} AS spark-jars

FROM apache/spark:3.5.0

USER root

COPY lakehouse/spark/spark-runtime-requirements.txt /tmp/spark-runtime-requirements.txt
COPY lakehouse/spark/wheelhouse/ /tmp/wheelhouse/

RUN python3 -m pip install --no-cache-dir --no-index \
      --find-links=/tmp/wheelhouse \
      -r /tmp/spark-runtime-requirements.txt \
    && rm -rf /tmp/wheelhouse /tmp/spark-runtime-requirements.txt

COPY --from=spark-jars /opt/spark/extra-jars/*.jar /opt/spark/jars/
RUN python3 -m pip install --no-cache-dir PyYAML==6.0.2
COPY --chown=185:185 lakehouse/spark/ /opt/lakehouse/spark/
COPY --chown=185:185 lakehouse/api_models/ /opt/lakehouse/spark/api_models/

ENV PYTHONPATH=/opt/lakehouse/spark

WORKDIR /opt/lakehouse/spark
USER 185
