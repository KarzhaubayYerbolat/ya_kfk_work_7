# Задание 1. Kafka-кластер


В связи с ограниченным временем работа выполнена локально с Docker . Все основные технические требования задания реализованы.

## Ресурсы

- 3 брокера Kafka, у каждого 2 CPU и 2 GB RAM

## Параметры

- `default.replication.factor=3`, `min.insync.replicas=2`
- `log.cleanup.policy=delete`
- `log.retention.ms=604800000` (7 дней)
- `log.segment.bytes=1073741824` (1 GB)
- топик `users`: 3 партиции, репликация 3

## Запуск

```bash
pip install -r ../requirements.txt
docker compose up -d
docker logs -f init
python producer.py
python consumer.py
```

Сервис `init` создаёт топик и регистрирует схему `schema/user.avsc`.

## Результаты

![describe](screenshots/kfk_topics_describe.png)
![schema registry](screenshots/curl_subjects.png)
![schema registry](screenshots/curl_versions.png)
![producer](screenshots/producer_logs.png)
![consumer](screenshots/consumer_logs.png)
