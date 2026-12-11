# Big Data Phase 1 — Ethereum transaction replay

The Python replayer reads historical Ethereum transactions from Parquet in batches, encodes them as JSON, and publishes them to Apache Kafka at a configurable rate. Kafka Console Consumer displays the stored messages.

`Parquet dataset → Python Replayer → Apache Kafka → Kafka Console Consumer`

The project was tested on Linux. The Windows commands below are for PowerShell.

## Prerequisites and setup

Install Python 3.13, Git, and Docker with the Docker Compose plugin (Docker Desktop on Windows). The Compose file uses `apache/kafka:4.4.0`. The pinned Python dependencies are `pyarrow==23.0.1` and `confluent-kafka==2.13.2`.

Run the commands from the project root.

Linux:

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Windows PowerShell:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

For the remaining Python examples, use `python` on Linux with the environment activated. On Windows, replace `python` with `.\.venv\Scripts\python.exe`.

Place `ethereum_1.2M.parquet` in the project root or pass its path with `--input`. Quote the path if it contains spaces.

## Start Kafka and create the topic

Run these commands from either shell. Run the topic commands once the broker is ready.

```text
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic raw-tx-stream --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic raw-tx-stream
```

## Preview, publish, and inspect

Preview three JSON messages locally. The preview defaults to three if you omit `--limit`.

```text
python -m producer.replay --input ethereum_1.2M.parquet --preview --limit 3
```

Publish up to 10,000 transactions at a target rate of 100 messages per second. Publishing requires an explicit `--limit` and a positive `--rate`. The defaults for `--bootstrap-servers` and `--topic` are `127.0.0.1:9092` and `raw-tx-stream`.

```text
python -m producer.replay --input ethereum_1.2M.parquet --limit 10000 --rate 100
```

Read three messages from the beginning of the topic.

```text
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic raw-tx-stream --from-beginning --max-messages 3
```

The replayer preserves Parquet row order. It does not sort chronologically or handle missing data, since the eight required fields were verified to contain no nulls.

## Stop Kafka

`docker compose down` stops the environment and preserves the named `kafka-data` volume.
