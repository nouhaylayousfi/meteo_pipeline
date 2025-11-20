#!/bin/bash

BROKER="localhost:9092"
echo "Creating Kafka topics..."
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --create --topic data.raw.stream --partitions 6 --replication-factor 2
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --create --topic data.cleaned.stream --partitions 6 --replication-factor 2
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --create --topic data.features.hourly --partitions 6 --replication-factor 2
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --create --topic data.features.stream --partitions 6 --replication-factor 2
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --create --topic data.predictions.stream --partitions 6 --replication-factor 2
echo "liste des topics "
docker exec -it kafka kafka-topics --bootstrap-server $BROKER --list 
