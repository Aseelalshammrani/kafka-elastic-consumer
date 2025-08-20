# Kafka-Elastic Consumer API

A simple Node.js service that consumes messages from a Kafka topic and indexes them into an Elasticsearch index using an HTTP API interface.

## 🚀 Features

- Express.js server to start and stop Kafka consumer via HTTP requests
- KafkaJS-based Kafka consumer with retry logic
- Elasticsearch client with API key authentication
- JSON logs for Kafka and indexing operations
- Configurable using `.env` file

---

## 📦 Requirements

- Node.js (v18 or higher)
- Access to a Kafka cluster
- Access to a self-hosted Elasticsearch endpoint with an API key

---

## 📁 Environment Variables (`.env`)

Create a `.env` file in the root directory with the following:

```env
# App
PORT=3000

# Kafka
KAFKA_CLIENT_ID=kafka-elastic
KAFKA_BROKER=your.kafka.host:9092
KAFKA_MECHANISM=plain
KAFKA_USERNAME=your-kafka-username
KAFKA_PASSWORD=your-kafka-password
KAFKA_GROUP=elastic-group
KAFKA_TOPIC=your-kafka-topic

# Elasticsearch
ELASTICSEARCH_NODE=https://your-es-host:9200
ELASTICSEARCH_API_KEY=your-api-key-with-==
ELASTICSEARCH_INDEX_TEMPLATE=your-index-template
```

> ⚠️ `ELASTICSEARCH_NODE` must include `http://` or `https://`

---

## ▶️ Running the Server

Install dependencies:

```bash
npm install
```

Start the server:

```bash
node consumer.js
```

---

## 📡 API Endpoints

### `GET /`
**Purpose**: Health check  
**Response**:
```
Kafka-Elastic Consumer API is running.
```

---

### `POST /start`
**Purpose**: Start the Kafka consumer to listen and index messages  
**Response**:
```
Kafka Consumer started.
```

---

### `POST /stop`
**Purpose**: Stop the Kafka consumer  
**Response**:
```
Kafka Consumer stopped.
```

---

## 🐾 Log Format

The service logs key events in a structured format:

```
[INFO] Connected to Kafka, subscribing to topic: your-topic
[DEBUG] Received message from Kafka topic: your-topic { partition: 0, message: '...' }
[INFO] Indexed message to Elasticsearch { data: {...} }
[ERROR] Error processing message from Kafka { error: '...' }
```

---

## 🧪 Test the API

Use Postman or CURL:

```bash
# Health check
curl http://localhost:3000/

# Start consumer
curl -X POST http://localhost:3000/start

# Stop consumer
curl -X POST http://localhost:3000/stop
```

---

## 🧰 Notes

- This service assumes `transactionId` is present in each Kafka message and will use it as the document `_id` in Elasticsearch.
- Elasticsearch must be reachable from the machine running this service.
- Ensure VPN or firewall rules allow access to both Kafka and Elasticsearch.

---

## 📄 License

This project is private/internal and intended for organizational use only.