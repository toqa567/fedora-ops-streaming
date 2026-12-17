FROM eclipse-temurin:8-jre
RUN apt-get update && apt-get install -y curl procps && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz | tar -xz -C /opt && mv /opt/apache-flume-1.11.0-bin /opt/flume
ENV FLUME_HOME=/opt/flume
ENV PATH=/opt/flume/bin:$PATH
