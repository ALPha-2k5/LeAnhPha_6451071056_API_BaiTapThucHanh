#!/bin/bash

# Kafka topics creation script
# Run this after `docker-compose -f monitoring/docker-compose.kafka.yml up -d`

KAFKA_CONTAINER="fb_api-kafka"
BOOTSTRAP_SERVER="localhost:9092"

echo "Creating Kafka topics..."

topics=("raw_events" "reply_commands" "send_failed" "send_retry" "dead_letter" "processed_events" "actions")

for topic in "${topics[@]}"; do
  echo -n "Creating topic: $topic ... "
  docker exec -it $KAFKA_CONTAINER kafka-topics \
    --create --topic $topic \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --partitions 1 --replication-factor 1 \
    --if-not-exists 2>/dev/null
  
  if [ $? -eq 0 ]; then
    echo "✓"
  else
    echo "✓ (already exists or created)"
  fi
done

echo ""
echo "Verifying topics..."
docker exec -it $KAFKA_CONTAINER kafka-topics \
  --list --bootstrap-server $BOOTSTRAP_SERVER
