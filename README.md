## Kafka design and local setup

This repo provides a minimal Kafka-based design with a Python producer and consumer. Kafka runs via Docker (KRaft mode, no ZooKeeper). A `conda` environment isolates Python dependencies.

### Architecture
- Producer writes JSON events to a Kafka topic (default: `events`)
- Consumer reads from the topic and logs each message
- Local Kafka broker exposes `localhost:9094` for clients

### Prerequisites
- Docker and Docker Compose
- Conda (miniconda or anaconda)

### Create and activate conda env
```bash
conda create -n havells-kafka python=3.11 -y
conda activate havells-kafka
pip install -r requirements.txt
```

### Start Kafka
```bash
docker compose up -d
```

Verify broker:
```bash
docker compose logs -f kafka
```

### Configure environment
Copy `.env.example` to `.env` and adjust as needed.
```bash
cp .env.example .env
```

### Run producer and consumer
In separate terminals (same conda env):
```bash
python src/producer.py
```
```bash
python src/consumer.py
```

### Topic management (optional)
By default, auto-create topics is enabled. To pre-create topics, use admin clients or CLI tools.

### Clean up
```bash
docker compose down -v
```


