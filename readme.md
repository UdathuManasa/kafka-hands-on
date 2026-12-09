# Kafka Cluster Setup Using Docker Compose

## 1. Overview

This Docker Compose configuration creates a local Kafka cluster consisting of:

- **3 Kafka brokers:** `broker-1`, `broker-2`, `broker-3`
- **KRaft controllers:** Each broker also acts as a controller.
- **1 tools container:** Used to execute Kafka CLI commands.
- **3 persistent Docker volumes:** Store Kafka data independently for each broker.

We use **Confluent Kafka 7.6.1** and KRaft mode, so ZooKeeper is not required.

### Architecture

```text
                    Kafka Cluster
                 (kafka-classroom)
                         |
          +--------------+--------------+
          |              |              |
      broker-1        broker-2       broker-3
      Node ID: 1      Node ID: 2     Node ID: 3
          |              |              |
      Broker +       Broker +       Broker +
      Controller     Controller     Controller
          |              |              |
      Volume 1       Volume 2        Volume 3
          |              |              |
      29092          39092           49092
       Host            Host            Host
       Port            Port            Port

                   tools container
                  (Kafka CLI tools)
```

## 2. Docker Compose Services

### A. broker-1, broker-2, broker-3

These are three independent Kafka server containers.

Each container runs two roles:

- **Broker:** Handles producer requests, stores partition logs, replicates records and serves consumer fetch requests.
- **Controller:** Manages cluster metadata, broker membership, partition leadership and other cluster coordination operations.

We use combined broker/controller mode to keep the local learning environment simple.

In a production cluster, broker and controller roles can also be separated.

Each broker has a unique node ID:

| Container | Node ID | Host port | Internal port |
|---|---:|---:|---:|
| broker-1 | 1 | 29092 | 9092 |
| broker-2 | 2 | 39092 | 9092 |
| broker-3 | 3 | 49092 | 9092 |

### B. tools

The tools container uses the same Kafka image but does not run a Kafka broker.

It executes:

```bash
sleep infinity
```

This keeps the container running so we can execute Kafka CLI commands inside it.

Examples:

- `kafka-topics`
- `kafka-console-producer`
- `kafka-console-consumer`
- `kafka-consumer-groups`
- `kafka-configs`
- `kafka-get-offsets`
- `kafka-dump-log`

Example:

```powershell
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092 --list
```

Why do we use this container?

Docker Compose creates an internal network. Containers can communicate using their service names.

Therefore, the tools container can reach:

- `broker-1:9092`
- `broker-2:9092`
- `broker-3:9092`

We don't need to install Kafka CLI tools directly on Windows.

## 3. KRaft Configuration

### What is KRaft?

Earlier Kafka versions depended on ZooKeeper for cluster coordination and metadata management.

KRaft (Kafka Raft) replaces ZooKeeper with Kafka's own Raft-based metadata quorum.

Our configuration:

```text
process.roles=broker,controller
```

This means every Kafka node performs both roles.

### Controller quorum voters

```text
1@broker-1:9093
2@broker-2:9093
3@broker-3:9093
```

These are the three controller voters.

Each entry contains:

```text
node-id@hostname:controller-port
```

A majority of voters is required to maintain the controller quorum.

For three controllers:

- 3 running: quorum available.
- 2 running: quorum available.
- 1 running: quorum unavailable.

Therefore, our cluster can tolerate one controller failure while retaining quorum.

**Important:** Controller quorum and partition replication are separate concepts. A healthy controller quorum does not automatically mean every partition has all its replicas available.

## 4. Kafka Listeners and Networking

Kafka uses listeners to accept client and cluster communication.

We configured three listeners:

| Listener | Port | Purpose |
|---|---:|---|
| INTERNAL | 9092 | Communication between containers and Kafka clients inside Docker |
| CONTROLLER | 9093 | KRaft controller quorum communication |
| EXTERNAL | 29092 | Kafka clients running on the Windows host |

All three listeners use PLAINTEXT for this local learning environment.

### Internal communication

Inside Docker, services communicate using Docker DNS:

```text
broker-1:9092
broker-2:9092
broker-3:9092
```

Example:

```powershell
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --list
```

### External communication

Applications running directly on Windows use localhost and the mapped host ports:

```text
broker-1 -> localhost:29092
broker-2 -> localhost:39092
broker-3 -> localhost:49092
```

Example:

```text
localhost:29092,localhost:39092,localhost:49092
```

### What is advertised.listeners?

Kafka clients initially connect to a bootstrap server to obtain cluster metadata.

The broker then tells the client which addresses to use for the actual partition leaders.

That is why we configure advertised listeners.

- Internal clients receive addresses such as `broker-1:9092`.
- External clients receive addresses such as `localhost:29092`.

Without correct advertised listeners, a client might successfully connect initially but fail when trying to communicate with the partition leader.

## 5. Replication Configuration

Our cluster has three brokers, so we configure replication defaults of 3.

Important settings:

| Configuration | Value | Meaning |
|---|---:|---|
| Default replication factor | 3 | Default topic replica count |
| Offsets topic replication factor | 3 | Replication for consumer group offset storage |
| Transaction state log replication factor | 3 | Replication for transaction metadata |
| Minimum ISR | 2 | Minimum in-sync replicas required for `acks=all` writes |

### What is ISR?

ISR means In-Sync Replicas.

For a partition with replicas on brokers 1, 2 and 3:

```text
Replicas: 1,2,3
ISR:      1,2,3
```

If broker 3 falls behind or becomes unavailable:

```text
Replicas: 1,2,3
ISR:      1,2
```

With `min.insync.replicas=2`, an `acks=all` write can still be accepted with two ISR replicas.

If ISR drops below two, Kafka rejects the write.

**Remember:**

- Replication factor tells us how many replicas are configured.
- ISR tells us which replicas are currently in sync.
- `min.insync.replicas` defines the minimum ISR required for an `acks=all` write.

## 6. Persistent Volumes

Each broker has its own Docker named volume mounted at:

```text
/var/lib/kafka/data
```

Our volumes:

```text
broker-1-data
broker-2-data
broker-3-data
```

Why separate volumes?

Each broker maintains its own local Kafka data, including partition log segments and KRaft metadata.

Kafka records are stored on disk, not just in RAM.

### What happens when containers stop?

Normal shutdown:

```powershell
docker compose down
```

- Containers are removed.
- The Compose network is removed.
- Named volumes remain.
- Kafka data is preserved.

Restart:

```powershell
docker compose up -d --wait --wait-timeout 240
```

The containers are recreated using the existing volumes, so Kafka can recover its previous state.

### What happens during a full reset?

```powershell
docker compose down --volumes
```

- Containers are removed.
- Named volumes belonging to this Compose project are deleted.
- Kafka records, topics, offsets and persisted cluster metadata are lost.

Starting again:

```powershell
docker compose up -d --wait --wait-timeout 240
```

Creates fresh volumes and initializes a new empty Kafka cluster.

## 7. Other Important Configurations

### Auto topic creation disabled

```text
auto.create.topics.enable=false
```

Kafka will not automatically create a topic when a producer or consumer references a topic that does not exist.

We explicitly create topics using `kafka-topics`.

### Unclean leader election disabled

```text
unclean.leader.election.enable=false
```

Kafka avoids electing an out-of-sync replica as leader just to restore availability.

This prioritizes data consistency over availability in that situation.

### Inter-broker listener

```text
inter.broker.listener.name=INTERNAL
```

Brokers use the INTERNAL listener for inter-broker communication, including replica fetch traffic.

### Log directory

```text
log.dirs=/var/lib/kafka/data
```

This is where Kafka stores its local log segments and metadata.

### JVM heap

The configured heap is limited to keep the local learning cluster lightweight:

```text
KAFKA_HEAP_OPTS=-Xms256m -Xmx512m
```

## 8. Useful Docker Compose Commands

Run these commands from the folder containing `compose.yaml`.

| Command | Purpose |
|---|---|
| `docker compose up -d` | Start the cluster |
| `docker compose up -d --wait --wait-timeout 240` | Start and wait for services to become healthy |
| `docker compose ps` | Check container status |
| `docker compose logs --tail=80 broker-1 broker-2 broker-3` | Inspect broker logs |
| `docker compose stop broker-1` | Stop one broker |
| `docker compose start broker-1` | Start a stopped broker |
| `docker compose down` | Stop and remove containers while preserving named volumes |
| `docker compose down --volumes` | Remove containers and project volumes |

## 9. Important Concepts to Remember

1. **Broker:** Handles Kafka data operations and stores partition logs.
2. **Controller:** Manages cluster metadata and coordination.
3. **KRaft:** Uses a Raft-based controller quorum instead of ZooKeeper.
4. **Listener:** Defines where Kafka accepts connections.
5. **Advertised listener:** Defines the addresses Kafka gives back to clients.
6. **Bootstrap server:** Initial connection point used to discover cluster metadata.
7. **Replication factor:** Number of configured copies of a partition.
8. **ISR:** Replicas currently considered in sync.
9. **Persistent volume:** Stores broker data beyond container deletion.
10. **Tools container:** Provides Kafka CLI utilities without installing Kafka on the host.

**Overall architecture:** Docker Compose manages the containers and networking, Kafka brokers handle data storage and replication, KRaft controllers manage cluster metadata, and Docker volumes preserve the cluster's state.