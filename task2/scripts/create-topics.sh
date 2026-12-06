#!/usr/bin/env bash
for t in nifi-in nifi-out; do
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic $t --partitions 3 --replication-factor 1
done
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list
