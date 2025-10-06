Kafka-stack — project analysis and run guide

Repository contents (brief):
- `producer.py` — sample Python producer that sends JSON messages to topic `orders` using kafka-python.
- `consumer.py` — sample Python consumer that listens to topic `orders` and prints received messages.
- `docker-compose.yml` — Docker Compose file that starts Zookeeper, Kafka broker (Confluent image), and Kafka-UI.

Quick purpose

This repo is a minimal demo to run a local Kafka broker with tooling, and a small Python producer and consumer using the kafka-python client.

Contracts / assumptions

- Topic name used by both scripts: `orders`.
- Default bootstrap server used in Python scripts is `localhost:9092` (works when running producer/consumer on host, with Kafka's PLAINTEXT listener port 9092 published).
- When running the Python scripts inside Docker containers, use the internal bootstrap server address `kafka:19092` (the docker-compose exposes an internal listener at 19092, mapped to the container network name `kafka`).

How to run locally (Linux host)

1. Start the stack with Docker Compose:

```bash
docker-compose up -d
```

2. Wait a minute for Kafka to be ready. Check logs:

```bash
docker-compose logs -f kafka
```

3. (Optional) Create the `orders` topic if your scripts rely on it being present. You can create a topic inside the kafka container (example uses the bundled shell script):

```bash
# create topic 'orders' with 1 partition and replication factor 1
docker exec -it kafka bash -c \
  "kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true"
```

4. Run the consumer (on host):

```bash
python3 consumer.py
```

5. In another terminal run the producer (on host):

```bash
python3 producer.py
```

You should see the consumer print messages produced by the producer.

Notes about listeners and addresses

- `docker-compose.yml` config maps two listeners: PLAINTEXT at `9092` for host access (advertised as `localhost:9092`), and `DOCKER_INTERNAL` at `19092` advertised as `kafka:19092` for other containers. If you run the Python scripts inside a container on the same compose network, change `BOOTSTRAP_SERVERS` to `['kafka:19092']`.
- On some systems, advertising `localhost:9092` may not be reachable from other hosts — it's fine for local single-host dev setups.

Common issues & fixes

- "Connection refused": verify Kafka container is running and that the advertised listeners match the address you're using in the client.
- "NoBrokersAvailable/Timeout": Kafka not ready; check broker logs for startup errors or wait and retry.
- Topic not found: create the topic or set producer to auto-create topics (not recommended for production).

Suggested small improvements (I can implement):
- Add `requirements.txt` with pinned `kafka-python` version.
- Add a tiny health-check script or test that sends and consumes a message automatically.
- Add environment-variable based configuration to `producer.py` and `consumer.py` to avoid editing files to switch bootstrap servers.

ChatGPT-ready concise summary (paste this into ChatGPT if you want it to explain or integrate the project):

--begin summary--
Project: kafka-stack
Files:
  - producer.py: Python script using kafka-python to send JSON messages to Kafka topic `orders`. Uses BOOTSTRAP_SERVERS = ['localhost:9092'] by default. Sends a few sample messages then exits.
  - consumer.py: Python KafkaConsumer listening to `orders` (group `python-demo-group-1`) and printing messages. Uses value_deserializer json.loads.
  - docker-compose.yml: Starts Zookeeper, Confluent Kafka broker and Kafka-UI. Kafka exposes PLAINTEXT listener on host port 9092 and an internal listener on 19092 advertised as `kafka:19092`.
Assumptions:
  - Scripts run on the host should use `localhost:9092`.
  - Scripts run as containers should use `kafka:19092`.
How to run:
  1. docker-compose up -d
  2. (Optional) create topic `orders` inside the kafka container
  3. python3 consumer.py (host)
  4. python3 producer.py (host)
Potential pitfalls:
  - Mismatch between advertised.listeners and client bootstrap server address. Adjust BOOTSTRAP_SERVERS accordingly.
  - Kafka startup timing: wait for broker to be ready before producing.

--end summary--

If you'd like, I can:
- create `requirements.txt` (I added one in this repo),
- add env-var based config to the scripts,
- add a tiny automated integration test that runs producer -> consumer and asserts messages pass through.

README created alongside this analysis.
