# Runbook

**ProcessorDown**: `docker compose ps processor`, `docker compose logs processor`. If the container restarts, check Kafka reachability (`KAFKA_BOOTSTRAP`).

**HighInvalidEventRatio**: sample the DLQ: `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders.dlq --from-beginning --max-messages 5`. Each record carries `reason` and the original `payload`. A schema change upstream is the usual cause.

**StreamStalled**: the processor is up but nothing arrives. Check the producer, topic existence and consumer-group lag (`kafka-consumer-groups.sh --describe --group order-processor`).

**Slack webhook**: write the URL to `monitoring/slack_webhook_url` (git-ignored) and mount it at `/etc/alertmanager/slack_webhook_url`.
