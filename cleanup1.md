This section is the **Kafka lab cleanup and diagnostics procedure**. It teaches you how to check whether your cluster is healthy, safely stop it without losing data, and completely reset it when starting a new class.

There are three parts.

## **1. Cluster and topic diagnostics**

These commands help you inspect the current state of your Kafka cluster.

Since you're using PowerShell, run each command as a single line.

**A. Check running containers**

```
docker compose ps
```

This shows the status of your Docker services.

For example:

| Service  | Expected status |
| -------- | --------------- |
| broker-1 | Up              |
| broker-2 | Up              |
| broker-3 | Up              |
| tools    | Up              |

If a broker is exited or restarting, investigate it.

**B. Check broker logs**

```
docker compose logs --tail=80 broker-1 broker-2 broker-3
```

Shows the last 80 log lines from each broker.

Useful for diagnosing:

- Broker startup failures.
- Controller quorum problems.
- Replication errors.
- Network or listener problems.
- Storage errors.

**C. Check under-replicated partitions**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --under-replicated-partitions
```

This is an important Kafka health check.

Suppose you created a topic with replication factor 3:

```
Replicas: 1,2,3
Isr: 1,2
```

One replica is missing from the ISR. That partition is under-replicated.

The command lists partitions whose replica count in the ISR is lower than the configured replication factor.

- **No output:** No under-replicated partitions were found.
- **Output containing partitions:** Investigate why replicas are not caught up or available.

**D. Inspect topic configuration**

```
docker compose exec -T tools kafka-configs --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --entity-type topics --entity-name demo-profiles --describe
```

Shows configuration overrides for `demo-profiles`.

For example, you might see:

```
cleanup.policy=compact
delete.retention.ms=60000
min.cleanable.dirty.ratio=0.01
```

This helps verify that your topic has the settings you intended.

Note: This command shows topic-level overrides, not necessarily every effective broker or default configuration.

## **2. Stop the lab while preserving data**

```
docker compose down
```

This stops and removes the containers and Compose network.

But it **does not delete named Docker volumes**.

Your Kafka data remains stored in:

- `broker-1-data`
- `broker-2-data`
- `broker-3-data`

That includes:

- Topic records.
- Partition logs.
- Consumer group offsets.
- Kafka metadata stored in the broker data directories.

Later, run:

```
docker compose up -d --wait --wait-timeout 240
```

Kafka starts using the existing volumes, so your previous topics and records should still be there.

Think of this as shutting down your computer and starting it again without formatting its disk.

## **3. Full reset for the next class**

Destructive operation

```
docker compose down --volumes
```

This is different from ordinary `docker compose down`.

| Command                         | Containers | Named volumes | Kafka data |
| ------------------------------- | ---------- | ------------- | ---------- |
| `docker compose down`           | Removed    | Preserved     | Preserved  |
| `docker compose down --volumes` | Removed    | Deleted       | Deleted    |

After deleting the volumes, start a fresh cluster:

```
docker compose up -d --wait --wait-timeout 240
```

Kafka initializes its storage again. You get a fresh lab without the topics, records, consumer offsets, or previous cluster metadata.

**Important:** Only do this when you are ready to discard the entire lab's data.

## **Quick summary for your notes**

| Operation            | Command                                                    | Purpose                  |
| -------------------- | ---------------------------------------------------------- | ------------------------ |
| Check containers     | `docker compose ps`                                        | Cluster/container status |
| Inspect logs         | `docker compose logs --tail=80 broker-1 broker-2 broker-3` | Troubleshooting          |
| Check replication    | `kafka-topics --describe --under-replicated-partitions`    | Find unhealthy replicas  |
| Inspect topic config | `kafka-configs --describe`                                 | Verify topic settings    |
| Stop safely          | `docker compose down`                                      | Preserve data            |
| Resume lab           | `docker compose up -d`                                     | Reuse existing data      |
| Full reset           | `docker compose down --volumes`                            | Delete lab data          |

**My recommendation:** Since you've completed these Kafka exercises, use `docker compose down` for now. Preserve your work. When you begin the next class and explicitly want a clean environment, use `docker compose down --volumes`.

The most important distinction to remember is: **containers are not the data; volumes hold the persistent Kafka data.**