**A Kafka leader can be healthy and still reject writes because the minimum ISR requirement is not satisfied.**

# Strict durability and write rejection

## Step 1 - Create a topic requiring all three replicas

**Terminal A · Create topic**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-durability --replica-assignment 1:2:3 --config min.insync.replicas=3
```

Explanation:

- Replication factor = 3.
- Replicas are on brokers 1, 2, and 3.
- `min.insync.replicas=3` requires all three replicas to be in ISR for an `acks=all` write.

### Output
```
Created topic demo-durability.
```

## **Step 2 — Write successfully while all replicas are healthy**

**Terminal A · Produce baseline record**

```
@('accepted-with-three') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --producer-property acks=all --sync
```

This should succeed.

## **Step 3 — Stop one broker**

**Terminal A**

```
docker compose stop broker-3
```

We are stopping only one broker. Two brokers remain, preserving the KRaft controller majority.

**Output**

```
[+] stop 1/1
 ✔ Container kafka-classroom-broker-3-1 Stopped   
```

## **Step 4 — Verify ISR has shrunk to two**

**Terminal A**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-durability
```

Expected state:

```
Leader: 1
Replicas: 1,2,3
Isr: 1,2
```
```
[2026-12-09 17:57:44,461] WARN Couldn't resolve server broker-3:9092 from bootstrap.servers as DNS resolution failed for broker-3 (org.apache.kafka.clients.ClientUtils)
Topic: demo-durability  TopicId: 948MA0GVT_OpCRw3Dr_bcQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=3,unclean.leader.election.enable=false
        Topic: demo-durability  Partition: 0    Leader: 2       Replicas: 1,2,3 Isr: 2,1
```
The actual leader is broker 2.

Do not continue until ISR contains exactly two IDs.

Why? We want to ensure Kafka has recognized broker 3's departure before attempting the write.

## **Step 5 — Intentionally attempt a write that should fail**

**Terminal A · Produce**

```
@('must-be-rejected') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --producer-property acks=all --producer-property enable.idempotence=true --producer-property request.timeout.ms=3000 --producer-property delivery.timeout.ms=10000 --producer-property max.block.ms=10000 --sync
```

Expected error messages may include:

```
NOT_ENOUGH_REPLICAS
NotEnoughReplicasException
```
### We can see it retired 3 times because of one broker is down we cannot able to full fill replication factor
```
[2026-12-09 17:59:11,497] WARN Couldn't resolve server broker-3:9092 from bootstrap.servers as DNS resolution failed for broker-3 (org.apache.kafka.clients.ClientUtils)
[2026-12-09 17:59:13,039] WARN [Producer clientId=console-producer] Got error produce response with correlation id 5 on topic-partition demo-durability-0, retrying (2 attempts left). Error: NOT_ENOUGH_REPLICAS (org.apache.kafka.clients.producer.internals.Sender)
[2026-12-09 17:59:13,164] WARN [Producer clientId=console-producer] Got error produce response with correlation id 6 on topic-partition demo-durability-0, retrying (1 attempts left). Error: NOT_ENOUGH_REPLICAS (org.apache.kafka.clients.producer.internals.Sender)
[2026-12-09 17:59:13,268] WARN [Producer clientId=console-producer] Got error produce response with correlation id 7 on topic-partition demo-durability-0, retrying (0 attempts left). Error: NOT_ENOUGH_REPLICAS (org.apache.kafka.clients.producer.internals.Sender)
java.util.concurrent.ExecutionException: org.apache.kafka.common.errors.NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required.
        at org.apache.kafka.clients.producer.internals.FutureRecordMetadata.valueOrError(FutureRecordMetadata.java:97)
        at org.apache.kafka.clients.producer.internals.FutureRecordMetadata.get(FutureRecordMetadata.java:65)
        at org.apache.kafka.clients.producer.internals.FutureRecordMetadata.get(FutureRecordMetadata.java:30)
        at kafka.tools.ConsoleProducer$.send(ConsoleProducer.scala:115)
        at kafka.tools.ConsoleProducer$.loopReader(ConsoleProducer.scala:90)
        at kafka.tools.ConsoleProducer$.main(ConsoleProducer.scala:99)
        at kafka.tools.ConsoleProducer.main(ConsoleProducer.scala)
Caused by: org.apache.kafka.common.errors.NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required.

```

The producer may retry and eventually report a timeout.

This is the expected failure, not a problem with your setup.

**Why does it fail?**

- Leader is healthy.
- Two replicas are in ISR.
- Topic requires three replicas.
- Producer requests `acks=all`.
- Kafka refuses to acknowledge the write because the minimum ISR requirement is not satisfied.

## **Step 6 — Verify the rejected record was not appended**

**Terminal A**

```
docker compose exec -T tools kafka-get-offsets --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --time -1
```

Expected:

```
demo-durability:0:1
```

Why offset 1?

| Record              | Offset       |
| ------------------- | ------------ |
| accepted-with-three | 0            |
| must-be-rejected    | Not appended |

The log end offset remains 1.

Note: a producer timeout alone doesn't prove that a record wasn't appended. This is why we verify the log end offset. This exercise avoids ambiguity by waiting for ISR to shrink before sending the rejected record.

**Print the output (consume the messages)**
```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --partition 0 --offset earliest --max-messages 2 --timeout-ms 15000
```
**Output we can see timeout occured**
```
[2026-12-09 18:04:17,029] WARN Couldn't resolve server broker-3:9092 from bootstrap.servers as DNS resolution failed for broker-3 (org.apache.kafka.clients.ClientUtils)
accepted-with-three
[2026-12-09 18:04:32,609] ERROR Error processing message, terminating consumer process:  (kafka.tools.ConsoleConsumer$)
org.apache.kafka.common.errors.TimeoutException
Processed a total of 1 messages
```


**Step 7 - Restore broker 3**

**Terminal A**

```
docker compose start broker-3
```
**Output**
```
[+] start 1/1
 ✔ Container kafka-classroom-broker-3-1 Started 
```
Then:

```
docker compose up -d --wait --wait-timeout 240
```
**Output**
```
[+] up 4/4
 ✔ Container kafka-classroom-broker-1-1 Healthy                                                                     0.6s
 ✔ Container kafka-classroom-broker-2-1 Healthy                                                                     0.6s
 ✔ Container kafka-classroom-broker-3-1 Healthy                                                                     0.6s
 ✔ Container kafka-classroom-tools-1    Healthy                                                                     0.5s
```
Check ISR:

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-durability
```

Wait until you see:

```
Topic: demo-durability  TopicId: 948MA0GVT_OpCRw3Dr_bcQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=3,unclean.leader.election.enable=false
        Topic: demo-durability  Partition: 0    Leader: 1       Replicas: 1,2,3 Isr: 2,1,3
```

## **Step 8 — Write successfully after recovery**

**Terminal A**

```
@('accepted-after-recovery') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --producer-property acks=all --sync
```

This should succeed.

## **Step 9 — Read the successful records**

**Terminal A**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --partition 0 --offset earliest --max-messages 2 --timeout-ms 15000
```

Expected:

```
accepted-with-three
accepted-after-recovery
Processed a total of 2 messages
```

## **What you learned**

| Configuration                    | Behavior                                 |
| -------------------------------- | ---------------------------------------- |
| RF=3, min ISR=2, acks=all        | Writes can succeed with two ISR replicas |
| RF=3, min ISR=3, acks=all        | Writes require all three ISR replicas    |
| Leader healthy, ISR=2, min ISR=3 | Writes are rejected                      |
| ISR recovers to 3                | Writes can succeed again                 |

**Interview takeaway:** Replication factor controls how many copies Kafka maintains. Minimum ISR controls how many in-sync replicas must be available for an `acks=all` write to be accepted.

Also remember: `min.insync.replicas` is a topic/broker configuration, while `acks` is a producer configuration.
The difference is that acks tells Kafka what acknowledgement the producer wants, whereas min.insync.replicas tells Kafka the minimum replication condition it must enforce before accepting a write.

--------------------------------------------------------------------------------------------------------------------

**1. acks - Producer-side configuration**
The producer decides how much acknowledgement it wants before considering a message successfully written.

There are three options:

| Value	      |          Meaning                                                            |
| ------------| --------------------------------------------------------------------------- |
| acks=0	  |     Producer doesn't wait for broker acknowledgement.                       |
| acks=1	  |     Producer waits for the leader to acknowledge the write.                 |
| acks=all    |     Producer waits for acknowledgement from all currently in-sync replicas. |

Example:
```
docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-durability --producer-property acks=all
```
Here, the producer says:

"I'm not considering this write successful until Kafka acknowledges it according to the acks=all requirement."

**2. min.insync.replicas - Broker/topic-side configuration**
This configuration defines the minimum number of replicas that must be in the ISR for an acks=all write to be accepted.

For example:
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --alter --topic demo-durability --config min.insync.replicas=2
```

Here, the topic says:

"I will not accept an acks=all write unless at least two replicas are in sync."

--------------------------------------------------------------------------------------------------------------------------------

We'll change the existing `demo-durability` topic to `min.insync.replicas=2`, keep the producer at `acks=all`, and test a write while one broker is stopped.


## Step 1 — Change minimum ISR to 2

**Terminal A · Update topic configuration**

```
docker compose exec -T tools kafka-configs --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --entity-type topics --entity-name demo-durability --alter --add-config min.insync.replicas=2
```

This changes the topic's configuration without recreating the topic or deleting existing records.
**Output**
```
Completed updating config for topic demo-durability.
```

## Step 2 — Verify the configuration

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-durability
```
**Output**
```
Topic: demo-durability  TopicId: 948MA0GVT_OpCRw3Dr_bcQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false
        Topic: demo-durability  Partition: 0    Leader: 1       Replicas: 1,2,3 Isr: 2,1,3
```
**Alternative command**
```
docker compose exec -T tools kafka-configs --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --entity-type topics --entity-name demo-durability --describe
```
**Output**
```
Dynamic configs for topic demo-durability are:
  min.insync.replicas=2 sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:min.insync.replicas=2, STATIC_BROKER_CONFIG:min.insync.replicas=2, DEFAULT_CONFIG:min.insync.replicas=1}
```

Look for:

```
Configs: min.insync.replicas=2
```

Also verify that ISR contains two brokers:

```
Replicas: 1,2,3 Isr: 1,2
```

The actual leader and ISR order may differ.

## Step 2.1 - Stop the broker 3
```
docker compose stop broker-3
```

We are stopping only one broker. Two brokers remain, preserving the KRaft controller majority.

**Output**

```
[+] stop 1/1
 ✔ Container kafka-classroom-broker-3-1 Stopped   
```

## Step 3 - Produce a new record using acks=all

```
@('accepted-with-two-replicas') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092 --topic demo-durability --producer-property acks=all --sync
```

Expected: successful write

Why? Because:

- Producer requests `acks=all`.
- Two replicas are in ISR.
- Topic requires a minimum of two.
- The requirement is satisfied.

## **Step 4 — Check the log end offset**

```
docker compose exec -T tools kafka-get-offsets --bootstrap-server broker-1:9092,broker-2:9092 --topic demo-durability --time -1
```

Expected:

```
demo-durability:0:3
```

Assuming your earlier rejected write was not appended, the records are now:

| Offset | Record                     |
| ------ | -------------------------- |
| 0      | accepted-with-three        |
| 1      | accepted-after-recovery    |
| 2      | accepted-with-two-replicas |

## Step 5 — Read the records

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092 --topic demo-durability --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000
```
**Output**
```
accepted-with-three
accepted-after-recovery
accepted-with-two-replicas
Processed a total of 3 messages
```


## **What did we prove?**

With RF=3:

| ISR | min ISR | acks | Result   |
| --- | ------- | ---- | -------- |
| 3   | 3       | all  | Accepted |
| 2   | 3       | all  | Rejected |
| 2   | 2       | all  | Accepted |
| 1   | 2       | all  | Rejected |

**The important lesson:** `acks=all` does not mean all configured replicas must be available. `min.insync.replicas` determines the minimum acceptable ISR size.

After this experiment, restore broker 3 and verify that all three replicas return to ISR.