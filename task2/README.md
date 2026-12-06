# Задание 2. Интеграция Kafka с Apache NiFi

Kafka запущена локально в Docker Desktop (причина — см. `task1/README.md`).

## Схема

```
producer.py -> [nifi-in] -> NiFi: ConsumeKafka -> PublishKafka -> [nifi-out] -> consumer.py
                                              \-> PutFile -> ./output/
```

## Файлы

```
docker-compose.yml        zookeeper, kafka, nifi 1.25.0
scripts/create-topics.sh  топики nifi-in, nifi-out
setup_flow.py             создание и запуск потока через NiFi REST API
producer.py / consumer.py продюсер в nifi-in, консьюмер из nifi-out
```

## Запуск

```bash
pip install -r ../requirements.txt
mkdir -p output && chmod 777 output
docker compose up -d
docker compose ps
bash scripts/create-topics.sh
python setup_flow.py          # ждёт старта NiFi (~1-2 мин)
python producer.py
python consumer.py
```

UI NiFi: http://localhost:8080/nifi

## Проверка

```bash
# данные в топике
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic nifi-out --from-beginning
# логи NiFi
docker logs nifi | grep -iE "ConsumeKafka|PublishKafka|PutFile"
# записанные файлы
ls output/
```

## Результаты

![services](screenshots/running_services.png)
![producer](screenshots/producer.png)
![console-consumer](screenshots/kfk_console_consumer.png)
![nifi-logs](screenshots/nifi_logs.png)

