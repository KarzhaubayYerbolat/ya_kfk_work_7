#!/usr/bin/env bash
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --if-not-exists \
  --topic users --partitions 3 --replication-factor 3 \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config segment.bytes=1073741824 \
  --config min.insync.replicas=2

docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic users
