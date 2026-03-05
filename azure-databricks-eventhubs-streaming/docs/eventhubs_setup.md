# Azure Event Hubs setup notes (Databricks)

Event Hubs supports a Kafka-compatible endpoint. In Databricks Structured Streaming, you can read like Kafka.

## Typical config keys
- bootstrap.servers: `<NAMESPACE>.servicebus.windows.net:9093`
- topic: `your-topic`
- security.protocol: `SASL_SSL`
- sasl.mechanism: `PLAIN`
- sasl.jaas.config:
  `org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="<EVENT_HUBS_CONNECTION_STRING>";`

## Recommended production practices
- Store secrets in Databricks Secret Scope / Key Vault-backed scope
- Write checkpoints to ADLS
- Use Auto Loader where applicable for file-based streams
- Apply schema enforcement at the Silver layer
