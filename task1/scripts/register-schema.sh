#!/usr/bin/env bash
cd "$(dirname "$0")/.."
SCHEMA=$(tr -d '\n' < schema/user.avsc | sed 's/"/\\"/g')

curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data "{\"schema\": \"$SCHEMA\"}" http://localhost:8081/subjects/users-value/versions
echo
curl -s http://localhost:8081/subjects
echo
curl -s -X GET http://localhost:8081/subjects/users-value/versions
echo
