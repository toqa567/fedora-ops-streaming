# Fedora Ops - Real-Time Streaming Pipeline

Streams Fedora Linux activity (shell commands, failed logins, system errors)
into a live Grafana dashboard.

    journald + bash hook -> collector.py -> events.log -> Flume -> Kafka -> Spark -> Loki -> Grafana

## Files
- collector.py   : reads journald, writes important events to events.log
- flume-ops.conf : Flume agent (events.log -> Kafka topic ops-events)
- spark_ops.py   : Spark Structured Streaming, classifies events, pushes to Loki
- dashboard.json : Grafana dashboard (uid ops-live)
- flume/Dockerfile : builds the Flume image (Flume 1.11.0 on Java 8)

## Classes
command, command_failed (rc != 0 and != 130), login_failed, system_error, warning

## Run (order matters)
1. Docker network: docker network create fedora-ops_default
2. Kafka (apache/kafka:3.8.0) as ops-kafka, then create topic ops-events
3. Loki (grafana/loki:3.3.2) as ops-loki on port 3100
4. Grafana as ops-grafana on port 3001, add Loki datasource (uid ops-loki)
5. python3 collector.py  (on the host)
6. Flume container (image built from flume/Dockerfile) with -v this-folder:/data:z
7. Spark container (apache/spark:3.5.3-python3) running spark_ops.py
8. Import dashboard.json into Grafana

## Note
The bash hook lives in /etc/profile.d/zz-cmdlog.sh and logs each command with its exit code to journald (tag bash-cmd).
