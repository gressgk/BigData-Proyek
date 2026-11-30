FROM apache/hadoop:3.4.2

USER root

ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV HADOOP_MAPRED_HOME=/opt/hadoop

WORKDIR /opt/hadoop

RUN mkdir -p /data/namenode /data/datanode /workspace \
    && chown -R hadoop /data /workspace

COPY config/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY config/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml
COPY config/mapred-site.xml /opt/hadoop/etc/hadoop/mapred-site.xml
COPY config/yarn-site.xml /opt/hadoop/etc/hadoop/yarn-site.xml

USER hadoop