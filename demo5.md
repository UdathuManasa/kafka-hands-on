# **Demo 5 — Stop the actual partition leader**

Run from the directory containing compose.yaml. All commands below are PowerShell-compatible and on one line.

## **Step 1 — Create a replicated topic**

**Terminal A · Create topic**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-failover --replica-assignment 1:2:3 --config min.insync.replicas=2
```

Here:

- `--replica-assignment 1:2:3` means partition 0 has replicas on brokers 1, 2, and 3.
- The first broker ID (`1`) is initially the preferred leader.
- `min.insync.replicas=2` means at least two replicas must be in sync for an `acks=all` write to succeed.

### Output
Created topic demo-failover.

## **Step 2 — Write a record before failure**

**Terminal A · Produce**

```
@('before-failure') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-failover --producer-property acks=all --sync
```

Expected message:

```
before-failure
```

## **Step 3 — Inspect the leader and ISR**

**Terminal A · Describe topic**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover
```

You should see something similar to:

```
Topic: demo-failover    TopicId: wZ8NtLJKSu2xPOs5TAxICQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false

        Topic: demo-failover    Partition: 0    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3
```

The actual leader can vary, so don't assume it is broker 1.

Understand these fields:

| Field    | Meaning                                             |
| -------- | --------------------------------------------------- |
| Leader   | Broker handling reads and writes for this partition |
| Replicas | Brokers storing copies of this partition            |
| ISR      | Replicas currently considered in sync               |

**Before continuing:** Make sure all three broker IDs appear in ISR.

## **Step 4 — Discover and stop the actual leader**

The instructor uses Bash variables and `awk`. We'll use PowerShell to achieve the same result.

**Terminal A · Find the current leader**

```
$leaderOutput = docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover; $leaderLine = $leaderOutput | Select-String 'Partition: 0'; $leaderId = [regex]::Match($leaderLine.ToString(), 'Leader:\s+(\d+)').Groups[1].Value; Write-Host "Current partition leader: $leaderId"
```

Check that the displayed leader ID is `1`, `2`, or `3`.
### Output

```
Current partition leader: 1
```

**Terminal A · Stop that leader**

```
if ($leaderId -in @('1','2','3')) { docker compose stop "broker-$leaderId" } else { Write-Host "No valid leader found. Do not stop anything." }
```

This stops the actual leader rather than blindly stopping broker 1.

### Output
```
[+] stop 1/1
 ✔ Container kafka-classroom-broker-1-1 Stopped  
```

## **Step 5 — Observe leader failover**

**Terminal A · Describe topic again**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover
```

Expected state:

- Leader should be a different broker.
- ISR should contain two broker IDs.
- The stopped broker should no longer be in ISR.

For example:

```
[2026-12-09 15:53:03,839] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
Topic: demo-failover    TopicId: wZ8NtLJKSu2xPOs5TAxICQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false
        Topic: demo-failover    Partition: 0    Leader: 2       Replicas: 1,2,3 Isr: 2,3
```

The exact leader and ISR order may differ.

If you see connection warnings for the stopped broker, that is expected. Kafka clients can discover and communicate with surviving brokers.

## **Step 6 — Write through the surviving brokers**

**Terminal A · Produce another record**

```
@('after-failure') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-failover --producer-property acks=all --producer-property delivery.timeout.ms=30000 --producer-property request.timeout.ms=10000 --sync
```

Expected:

```
after-failure

[2026-12-09 15:54:19,155] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
```

The producer may initially report connection errors while discovering the new leader. It should eventually succeed if the surviving brokers are healthy.

If it fails, don't keep retrying blindly. Check the topic description and ISR first.

## **Step 7 — Read both records**

**Terminal A · Consume**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-failover --partition 0 --offset earliest --max-messages 2 --timeout-ms 30000 --property print.offset=true
```

Expected output:

```
before-failure
after-failure
```
[2026-12-09 15:55:14,392] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
Offset:0        before-failure
Offset:1        after-failure
Processed a total of 2 messages

The offsets should be:

| Record         | Offset |
| -------------- | ------ |
| before-failure | 0      |
| after-failure  | 1      |

This demonstrates that the surviving replicas can continue serving the partition after leader failure.

## **Step 8 — Restore all three brokers**

**Terminal A · Start brokers**

```
docker compose start broker-1 broker-2 broker-3
```

### Output
```
[+] start 1/1
 ✔ Container kafka-classroom-broker-1-1 Started  
```
Then:

```
docker compose up -d --wait --wait-timeout 240
```
### Output

```
[+] up 4/4
 ✔ Container kafka-classroom-broker-3-1 Healthy                                                                                          0.6s
 ✔ Container kafka-classroom-tools-1    Healthy                                                                                          0.6s
 ✔ Container kafka-classroom-broker-1-1 Healthy                                                                                          0.6s
 ✔ Container kafka-classroom-broker-2-1 Healthy                                                                                          0.6s
```
**Terminal A · Verify replica recovery**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover
```

Wait until you see all three replicas in ISR:

```
Topic: demo-failover    TopicId: wZ8NtLJKSu2xPOs5TAxICQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false
        Topic: demo-failover    Partition: 0    Leader: 2       Replicas: 1,2,3 Isr: 2,3,1
```

The order can vary. Don't proceed to another failure exercise until all three replicas have caught up.

## **What this teaches**

**Before failure**

**Broker 1**

In ISR

**Broker 2**

In ISR

**Broker 3**

In ISR

Leader: one of the three brokers

**After leader failure**

**Broker 1 stopped**

Offline

**Broker 2**

In ISR

**Broker 3**

In ISR

A surviving in-sync replica becomes the new leader.

**Key interview concepts:**

1. A partition has one leader at a time.
2. Followers replicate the leader's log.
3. ISR means replicas sufficiently caught up to participate in safe replication.
4. With `acks=all` and `min.insync.replicas=2`, writes can continue with two in-sync replicas.
5. KRaft needs a majority of controllers. Two out of three can maintain quorum.
6. Graceful stopping demonstrates broker failover, not every possible abrupt-crash scenario.


**Verification**
## Stop the one broker again
```
if ($leaderId -in @('1','2','3')) { docker compose stop "broker-$leaderId" } else { Write-Host "No valid leader found. Do not stop anything." }
```
### Output

[+] stop 1/1
✔ Container kafka-classroom-broker-1-1 Stopped     3.5s
`                                                               ### Insert one more
```
 @('after-second-failure') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-failover --producer-property acks=all --producer-property delivery.timeout.ms=30000 --producer-property request.timeout.ms=10000 --sync
```

### Output
```
 [2026-12-09 16:02:38,378] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
 ```
### Check current state

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover
```
### Output
```
[2026-12-09 16:02:59,716] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
Topic: demo-failover    TopicId: wZ8NtLJKSu2xPOs5TAxICQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false
        Topic: demo-failover    Partition: 0    Leader: 2       Replicas: 1,2,3 Isr: 2,3
```

### Read through broker 3

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-3:9092 --topic demo-failover --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000 --property print.offset=true
```

### Output

Offset:0        before-failure
Offset:1        after-failure
Offset:2        after-second-failure
Processed a total of 3 messages

### Read through broker 2

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-2:9092 --topic demo-failover --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000 --property print.offset=true
```

### Output

Offset:0        before-failure
Offset:1        after-failure
Offset:2        after-second-failure
Processed a total of 3 messages

### Read through Broker 1


```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092 --topic demo-failover --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000 --property print.offset=true
```

### Output

[2026-12-09 16:11:50,143] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)

### Up the Broker 1 again
```
docker compose start broker-1
```
### Output
[+] start 1/1
 ✔ Container kafka-classroom-broker-1-1 Started 

### Read through Broker 1


```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092 --topic demo-failover --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000 --property print.offset=true
```

### Output

[2026-12-09 16:13:12,584] WARN [Consumer clientId=console-consumer, groupId=console-consumer-1694] Bootstrap broker broker-1:9092 (id: -1 rack: null) disconnected (org.apache.kafka.clients.NetworkClient)
[2026-12-09 16:13:13,749] WARN [Consumer clientId=console-consumer, groupId=console-consumer-1694] Connection to node -1 (broker-1/172.18.0.3:9092) could not be established. Broker may not be available. (org.apache.kafka.clients.NetworkClient)
[2026-12-09 16:13:13,750] WARN [Consumer clientId=console-consumer, groupId=console-consumer-1694] Bootstrap broker broker-1:9092 (id: -1 rack: null) disconnected (org.apache.kafka.clients.NetworkClient)
Offset:0        before-failure
Offset:1        after-failure
Offset:2        after-second-failure
Processed a total of 3 messages



### First find its partition directory:
```
docker compose exec broker-1 bash -c "grep '^log.dirs=' /etc/kafka/kafka.properties"
```
### Output

```
/var/lib/kafka/data
```

Let's use commands available in the container.

**Step 1 — List the Kafka data directory**

```
docker compose exec broker-1 bash -c "ls -lah /var/lib/kafka/data"
```

## Output

```
total 272K
drwxrwxr-x 63 appuser root    4.0K Dec  9 16:16 .
drwxrwx---  3 appuser root    4.0K Apr  3  2024 ..
-rw-r--r--  1 appuser appuser    0 Dec  7 20:51 .lock
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __cluster_metadata-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-1
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-10
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-11
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-12
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-13
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-14
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-15
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-16
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-17
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-18
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-19
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-2
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-20
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-21
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-22
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-23
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-24
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-25
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-26
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-27
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-28
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-29
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-3
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-30
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-31
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-32
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-33
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-34
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-35
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-36
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-37
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-38
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-39
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-4
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-40
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-41
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-42
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-43
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-44
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-45
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-46
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-47
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-48
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-49
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-5
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-6
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-7
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 19:53 __consumer_offsets-8
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 __consumer_offsets-9
-rw-r--r--  1 appuser appuser  249 Dec  7 20:51 bootstrap.checkpoint
-rw-r--r--  1 appuser appuser    0 Dec  7 20:51 cleaner-offset-checkpoint
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-crash-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-failover-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-groups-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-groups-1
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-groups-2
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-keys-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-keys-1
drwxr-xr-x  2 appuser appuser 4.0K Dec  8 20:04 demo-keys-2
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-lag-0
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 demo-log-0
-rw-r--r--  1 appuser appuser    4 Dec  9 16:15 log-start-offset-checkpoint
-rw-r--r--  1 appuser appuser   86 Dec  7 20:51 meta.properties
-rw-r--r--  1 appuser appuser 1.4K Dec  9 16:15 recovery-point-offset-checkpoint
-rw-r--r--  1 appuser appuser 1.4K Dec  9 16:16 replication-offset-checkpoint
```

**Step 2 — Find the partition directory**

```
docker compose exec broker-1 bash -c "ls -lah /var/lib/kafka/data/demo-failover-0"
```

You should see files with names similar to:

```
total 28K
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 16:13 .
drwxrwxr-x 63 appuser root    4.0K Dec  9 16:16 ..
-rw-r--r--  1 appuser appuser  10M Dec  9 16:13 00000000000000000000.index
-rw-r--r--  1 appuser appuser  251 Dec  9 16:13 00000000000000000000.log
-rw-r--r--  1 appuser appuser  10M Dec  9 16:13 00000000000000000000.timeindex
-rw-r--r--  1 appuser appuser  102 Dec  9 16:01 00000000000000000002.snapshot
-rw-r--r--  1 appuser appuser   16 Dec  9 16:13 leader-epoch-checkpoint
-rw-r--r--  1 appuser appuser   43 Dec  9 15:48 partition.metadata
```

These are Kafka's local log segment and index files.

**Step 3 — Inspect broker 1's local records**

Use Kafka's dump-log utility:

```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
```

This should show the records stored in broker 1's local partition log, including their offsets and values.
### Output

```
Dumping /var/lib/kafka/data/demo-failover-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6001 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796831370766 size: 82 magic: 2 compresscodec: none crc: 638581570 isvalid: true
| offset: 0 CreateTime: 1796831370766 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: before-failure
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6002 producerEpoch: 0 partitionLeaderEpoch: 1 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 82 CreateTime: 1796831659601 size: 81 magic: 2 compresscodec: none crc: 3806106200 isvalid: true
| offset: 1 CreateTime: 1796831659601 keySize: -1 valueSize: 13 sequence: 0 headerKeys: [] payload: after-failure
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 0 lastSequence: 0 producerId: 5001 producerEpoch: 0 partitionLeaderEpoch: 3 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 163 CreateTime: 1796832158831 size: 88 magic: 2 compresscodec: none crc: 3408630412 isvalid: true
| offset: 2 CreateTime: 1796832158831 keySize: -1 valueSize: 20 sequence: 0 headerKeys: [] payload: after-second-failure
```

**Step 4 — Compare with broker 2**

```
docker compose exec broker-2 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
```

### Output

```
Dumping /var/lib/kafka/data/demo-failover-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6001 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796831370766 size: 82 magic: 2 compresscodec: none crc: 638581570 isvalid: true
| offset: 0 CreateTime: 1796831370766 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: before-failure
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6002 producerEpoch: 0 partitionLeaderEpoch: 1 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 82 CreateTime: 1796831659601 size: 81 magic: 2 compresscodec: none crc: 3806106200 isvalid: true
| offset: 1 CreateTime: 1796831659601 keySize: -1 valueSize: 13 sequence: 0 headerKeys: [] payload: after-failure
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 0 lastSequence: 0 producerId: 5001 producerEpoch: 0 partitionLeaderEpoch: 3 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 163 CreateTime: 1796832158831 size: 88 magic: 2 compresscodec: none crc: 3408630412 isvalid: true
| offset: 2 CreateTime: 1796832158831 keySize: -1 valueSize: 20 sequence: 0 headerKeys: [] payload: after-second-failure
```

This compares the local log contents on the two brokers.


## Third attempt to stop the broker

**Stop one broker-1**
```
if ($leaderId -in @('1','2','3')) { docker compose stop "broker-$leaderId" } else { Write-Host "No valid leader found. Do not stop anything." }
```
**Output**
```
[+] stop 1/1
 ✔ Container kafka-classroom-broker-1-1 Stopped                                                                                                         3.4s
```

**Insert one more**
```
@('after-third-failure') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-failover --producer-property acks=all --producer-property delivery.timeout.ms=30000 --producer-property request.timeout.ms=10000 --sync
```
**Output**
```
[2026-12-09 16:31:24,195] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
```

**check current statue**
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic demo-failover
```
**Output**
```
[2026-12-09 16:32:24,528] WARN Couldn't resolve server broker-1:9092 from bootstrap.servers as DNS resolution failed for broker-1 (org.apache.kafka.clients.ClientUtils)
Topic: demo-failover    TopicId: wZ8NtLJKSu2xPOs5TAxICQ PartitionCount: 1       ReplicationFactor: 3    Configs: min.insync.replicas=2,unclean.leader.election.enable=false
        Topic: demo-failover    Partition: 0    Leader: 2       Replicas: 1,2,3 Isr: 2,3

```

**Read the log file of broker-2**
```
docker compose exec broker-2 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
Dumping /var/lib/kafka/data/demo-failover-0/00000000000000000000.log
```
**Output**
```
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6001 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796831370766 size: 82 magic: 2 compresscodec: none crc: 638581570 isvalid: true
| offset: 0 CreateTime: 1796831370766 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: before-failure
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6002 producerEpoch: 0 partitionLeaderEpoch: 1 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 82 CreateTime: 1796831659601 size: 81 magic: 2 compresscodec: none crc: 3806106200 isvalid: true
| offset: 1 CreateTime: 1796831659601 keySize: -1 valueSize: 13 sequence: 0 headerKeys: [] payload: after-failure
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 0 lastSequence: 0 producerId: 5001 producerEpoch: 0 partitionLeaderEpoch: 3 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 163 CreateTime: 1796832158831 size: 88 magic: 2 compresscodec: none crc: 3408630412 isvalid: true
| offset: 2 CreateTime: 1796832158831 keySize: -1 valueSize: 20 sequence: 0 headerKeys: [] payload: after-second-failure
baseOffset: 3 lastOffset: 3 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6003 producerEpoch: 0 partitionLeaderEpoch: 5 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 251 CreateTime: 1796833884443 size: 87 magic: 2 compresscodec: none crc: 4149275414 isvalid: true
| offset: 3 CreateTime: 1796833884443 keySize: -1 valueSize: 19 sequence: 0 headerKeys: [] payload: after-third-failure
```
Now you can see all 4 records

**Try to read from broker 1 which is not working**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
```
**Output**
```
service "broker-1" is not running
```

**Up the Broker-1**
```
docker compose start broker-1
```
**Output**
```
[+] start 1/1
 ✔ Container kafka-classroom-broker-1-1 Started   
```  
**Now read the log of broker 1 you can see last record is missing**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
```
**Output**
```
Dumping /var/lib/kafka/data/demo-failover-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6001 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796831370766 size: 82 magic: 2 compresscodec: none crc: 638581570 isvalid: true
| offset: 0 CreateTime: 1796831370766 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: before-failure
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6002 producerEpoch: 0 partitionLeaderEpoch: 1 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 82 CreateTime: 1796831659601 size: 81 magic: 2 compresscodec: none crc: 3806106200 isvalid: true
| offset: 1 CreateTime: 1796831659601 keySize: -1 valueSize: 13 sequence: 0 headerKeys: [] payload: after-failure
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 0 lastSequence: 0 producerId: 5001 producerEpoch: 0 partitionLeaderEpoch: 3 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 163 CreateTime: 1796832158831 size: 88 magic: 2 compresscodec: none crc: 3408630412 isvalid: true
| offset: 2 CreateTime: 1796832158831 keySize: -1 valueSize: 20 sequence: 0 headerKeys: [] payload: after-second-failure
```


**After few seconds broker-1 got updates**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-failover-0/00000000000000000000.log --print-data-log"
```
**Output**
```
Dumping /var/lib/kafka/data/demo-failover-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6001 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796831370766 size: 82 magic: 2 compresscodec: none crc: 638581570 isvalid: true
| offset: 0 CreateTime: 1796831370766 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: before-failure
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6002 producerEpoch: 0 partitionLeaderEpoch: 1 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 82 CreateTime: 1796831659601 size: 81 magic: 2 compresscodec: none crc: 3806106200 isvalid: true
| offset: 1 CreateTime: 1796831659601 keySize: -1 valueSize: 13 sequence: 0 headerKeys: [] payload: after-failure
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 0 lastSequence: 0 producerId: 5001 producerEpoch: 0 partitionLeaderEpoch: 3 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 163 CreateTime: 1796832158831 size: 88 magic: 2 compresscodec: none crc: 3408630412 isvalid: true
| offset: 2 CreateTime: 1796832158831 keySize: -1 valueSize: 20 sequence: 0 headerKeys: [] payload: after-second-failure
baseOffset: 3 lastOffset: 3 count: 1 baseSequence: 0 lastSequence: 0 producerId: 6003 producerEpoch: 0 partitionLeaderEpoch: 5 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 251 CreateTime: 1796833884443 size: 87 magic: 2 compresscodec: none crc: 4149275414 isvalid: true
| offset: 3 CreateTime: 1796833884443 keySize: -1 valueSize: 19 sequence: 0 headerKeys: [] payload: after-third-failure
```
