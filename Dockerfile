
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root

RUN python3 -m pip install --no-cache-dir boto3==1.45.1

# Hadoop 3.4.2 S3A connector
RUN python3 -c "import urllib.request; urllib.request.urlretrieve('https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar', '/opt/spark/jars/hadoop-aws-3.4.2.jar')"

# AWS SDK v2 bundle matching Hadoop 3.4.2
RUN python3 -c "import urllib.request; urllib.request.urlretrieve('https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar', '/opt/spark/jars/aws-sdk-bundle-2.29.52.jar')"

# Iceberg Spark runtime
RUN python3 -c "import urllib.request; urllib.request.urlretrieve('https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar', '/opt/spark/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar')"

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYSPARK_DRIVER_PYTHON=/usr/bin/python3

USER spark

WORKDIR /opt/spark/work-dir
