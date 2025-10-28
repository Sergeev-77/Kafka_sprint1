# 1. Развертывание кластера

корректируем, в случае необходимости, параметры конфигурации брокеров кластера в docker-compose.yml:

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3 (количестов реплик топика смещений)
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3       (фактор репликации по умолчанию для новых топиков)
      KAFKA_MIN_INSYNC_REPLICAS: 2              (минимальное количество реплик, которые должны подтвердить запись)
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"  (разрешение на автоматическое создание топиков)    

запуск кластера

`$>docker-compose up -d`

проверка, что все контейнеры поднялись:

`$>docker ps`

```console
CONTAINER ID   IMAGE                             COMMAND                  CREATED          STATUS          PORTS                                                             NAMES
1683e3de1281   provectuslabs/kafka-ui:latest     "/bin/sh -c 'java --…"   15 minutes ago   Up 15 minutes   0.0.0.0:8080->8080/tcp, [::]:8080->8080/tcp                       kafka-ui
c8075ae4a68b   confluentinc/cp-kafka:7.0.1       "/etc/confluent/dock…"   15 minutes ago   Up 15 minutes   0.0.0.0:9094->9092/tcp, [::]:9094->9092/tcp                       kafka-3
f53737c1d3af   confluentinc/cp-kafka:7.0.1       "/etc/confluent/dock…"   15 minutes ago   Up 15 minutes   0.0.0.0:9093->9092/tcp, [::]:9093->9092/tcp                       kafka-2
0ea87c4a2434   confluentinc/cp-kafka:7.0.1       "/etc/confluent/dock…"   15 minutes ago   Up 15 minutes   0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp                       kafka-1
387c4d8b2ee6   confluentinc/cp-zookeeper:7.0.1   "/etc/confluent/dock…"   15 minutes ago   Up 15 minutes   2888/tcp, 0.0.0.0:2181->2181/tcp, [::]:2181->2181/tcp, 3888/tcp   zookeeper
```

проверка что UI доступен: http://localhost:8080

# 2. Проверка работоспособности кластера

через графический интерфейс проверяем параметры конфигурации:

    log.dirs	        /var/lib/kafka/data
    zookeeper.connect	zookeeper:2181
    listeners	        PLAINTEXT://0.0.0.0:9092,PLAINTEXT_HOST://0.0.0.0:19092

создаем топик через графический интерфейс

проверка, что кластер возвращает список тем через командную строку хостовой машины:

```console
$>sudo apt-get install kafkacat
$>kcat -b localhost:19092 -L


Metadata for all topics (from broker -1: localhost:19092/1):
3 brokers:
broker 2 at localhost:19093 (controller)
broker 3 at localhost:19094
broker 1 at localhost:19092
1 topics:
topic "test" with 3 partitions:
partition 0, leader 2, replicas: 2,3,1, isrs: 2,3,1
partition 1, leader 3, replicas: 3,1,2, isrs: 3,1,2
partition 2, leader 1, replicas: 1,2,3, isrs: 1,2,3
```

# 3. Создаем топик для Практики 2

создание (с хостовой машины)

```console
$>sudo docker exec -it kafka-1 \
  kafka-topics --create \
  --bootstrap-server kafka-1:9092 \
  --topic practice2 \
  --partitions 3 \
  --replication-factor 2
Created topic practice2.
```

проверка (с хостовой машины)

```console
$>sudo docker exec -it kafka-1 \
  kafka-topics --describe \
  --bootstrap-server kafka-1:9092 \
  --topic practice2 
 Topic: practice2        TopicId: _cJJDGRESX-S7wCS8sXz9g PartitionCount: 3       ReplicationFactor: 2    Configs: min.insync.replicas=2
        Topic: practice2        Partition: 0    Leader: 2       Replicas: 2,1   Isr: 2,1
        Topic: practice2        Partition: 1    Leader: 3       Replicas: 3,2   Isr: 3,2
        Topic: practice2        Partition: 2    Leader: 1       Replicas: 1,3   Isr: 1,3
 ```

# 4. Запускаем приложения

терминал 1 : продьюсер
```console
$>python3 producer.py
```

терминал 2 : потребитель по одному сообщению
```console
$>python3 single_consumer.py
```

терминал 3 : потребитель батчами
```console
$>python3 batch_consumer.py
```

Скриншот

![](/ss.png)