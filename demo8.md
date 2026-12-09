**Log Compaction**.

we'll learn how Kafka preserves the latest value for each key while removing obsolete values.

# **Demo 8 — Keep the latest value per key**

## **First understand the difference**

Suppose we have these messages:

| Offset | Key   | Value |
| ------ | ----- | ----- |
| 0      | alice | v1    |
| 1      | alice | v2    |
| 2      | bob   | v1    |

With compaction, Kafka eventually removes the obsolete `alice:v1`, but retains `alice:v2` and `bob:v1`.

**Before compaction**

`alice → v1`

Old value

`alice → v2`

Latest value

`bob → v1`

Latest value

**After compaction**

`alice → v2`

Retained

`bob → v1`

Retained

Notice: Kafka doesn't simply delete everything except the latest message globally. It preserves the latest value **per key**.

## Step 1 — Create a compacted topic

Run:

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-profiles --partitions 1 --replication-factor 3 --config cleanup.policy=compact --config segment.ms=1000 --config min.cleanable.dirty.ratio=0.01 --config min.compaction.lag.ms=0 --config max.compaction.lag.ms=10000 --config delete.retention.ms=60000
```
**Output**
```
Created topic demo-profiles.
```
Let's understand the configurations:

| Configuration                    | Meaning                                                                           |
| -------------------------------- | --------------------------------------------------------------------------------- |
| `cleanup.policy=compact`         | Enable log compaction                                                             |
| `segment.ms=1000`                | Roll segments approximately every second                                          |
| `min.cleanable.dirty.ratio=0.01` | Allow compaction with a very small dirty portion                                  |
| `min.compaction.lag.ms=0`        | No minimum delay before a record becomes eligible                                 |
| `max.compaction.lag.ms=10000`    | Maximum time a record should remain eligible for compaction to be delayed         |
| `delete.retention.ms=60000`      | Keep tombstones for approximately 60 seconds after compaction makes them eligible |

Important: `segment.ms` doesn't guarantee a segment rolls exactly every second. A later append is useful to trigger rolling.

## Step 2 — Write Alice's two versions and Bob's value

```
@('alice:v1','alice:v2','bob:v1') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --property parse.key=true --property key.separator=: --producer-property acks=all --sync
```

What does `parse.key=true` do?

Normally, Kafka console producer treats the entire line as a message value.

With `parse.key=true` and `key.separator=:`, it splits the input:

```
alice:v1
```

Into:

```
Key   = alice
Value = v1
```

Likewise:

```
alice:v2
```

Becomes:

```
Key   = alice
Value = v2
```

Both Alice messages go to the same partition because they have the same key.
**Check the message (consuming) Read the current log**
```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --partition 0 --offset earliest --timeout-ms 10000 --property print.key=true --property print.offset=true --property key.separator=:
```
**Output**
```
Offset:1:alice:v2
Offset:2:bob:v1
[2026-12-09 19:40:22,576] ERROR Error processing message, terminating consumer process:  (kafka.tools.ConsoleConsumer$)
org.apache.kafka.common.errors.TimeoutException
Processed a total of 2 messages
```

## Step 3 — Roll the segment

Wait two seconds:

```
Start-Sleep -Seconds 2
```

Write a marker:

```
@('marker:roll-1') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --property parse.key=true --property key.separator=: --producer-property acks=all --sync
```

Our log now conceptually looks like:

| Offset | Key    | Value  |
| ------ | ------ | ------ |
| 0      | alice  | v1     |
| 1      | alice  | v2     |
| 2      | bob    | v1     |
| 3      | marker | roll-1 |

The marker helps make the earlier segment eligible for compaction.


## Step 4 — Read the current log

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --partition 0 --offset earliest --timeout-ms 10000 --property print.key=true --property print.offset=true --property key.separator=:
```
**Output**
```
Offset:1:alice:v2
Offset:2:bob:v1
Offset:3:marker:roll-1
[2026-12-09 19:42:07,837] ERROR Error processing message, terminating consumer process:  (kafka.tools.ConsoleConsumer$)
org.apache.kafka.common.errors.TimeoutException
Processed a total of 3 messages
```
You may initially see:

```
0:alice:v1
1:alice:v2
2:bob:v1
3:marker:roll-1
```
This is normal. Compaction is asynchronous.
Wait 10–30 seconds and run the same consumer command again.
Eventually, you may see:

```
1:alice:v2
2:bob:v1
3:marker:roll-1
```

Offset 0 is gone, but the remaining offsets are not renumbered.

**Important:** The active segment isn't compacted immediately. Compaction works on eligible closed segments.
**Check the log file we can see no offset 0**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-profiles-0/00000000000000000000.log --print-data-log"
```
**Output**
```
Dumping /var/lib/kafka/data/demo-profiles-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 1 lastSequence: 1 producerId: 7005 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796845159521 size: 75 magic: 2 compresscodec: none crc: 3909933431 isvalid: true
| offset: 1 CreateTime: 1796845159521 keySize: 5 valueSize: 2 sequence: 1 headerKeys: [] key: alice payload: v2
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 2 lastSequence: 2 producerId: 7005 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 75 CreateTime: 1796845160556 size: 73 magic: 2 compresscodec: none crc: 1889827852 isvalid: true
| offset: 2 CreateTime: 1796845160556 keySize: 3 valueSize: 2 sequence: 2 headerKeys: [] key: bob payload: v1
```
## Step 5 - Delete Bob using a tombstone

Now we learn something especially important.

In Kafka, deleting a key from a compacted topic is not done by sending the string `"null"`.

Instead, Kafka uses a special record:

```
Key   = bob
Value = actual null
```

This is called a **tombstone**.

Send it:

```
@('bob:NULL') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --property parse.key=true --property key.separator=: --property null.marker=NULL --producer-property acks=all --sync
```

Here, `--property null.marker=NULL` tells the console producer to interpret the token `NULL` as an actual null value.

It does not store the literal word `NULL`.
**After this**
```
 docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --partition 0 --offset earliest --timeout-ms 10000 --property print.key=true --property print.offset=true --property key.separator=:
```
**Output**
```
Offset:1:alice:v2
Offset:2:bob:v1
Offset:3:marker:roll-1
Offset:4:bob:null
[2026-12-09 19:47:45,811] ERROR Error processing message, terminating consumer process:  (kafka.tools.ConsoleConsumer$)
org.apache.kafka.common.errors.TimeoutException
Processed a total of 4 messages
```
**This file contains dumped data**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-profiles-0/00000000000000000004.log --print-data-log"
```
**output**
```
Dumping /var/lib/kafka/data/demo-profiles-0/00000000000000000004.log
Log starting offset: 4
baseOffset: 4 lastOffset: 4 count: 1 baseSequence: 0 lastSequence: 0 producerId: 9000 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796845649296 size: 71 magic: 2 compresscodec: none crc: 2046983351 isvalid: true
| offset: 4 CreateTime: 1796845649296 keySize: 3 valueSize: -1 sequence: 0 headerKeys: [] key: bob
```
**See what in log file**
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-profiles-0/00000000000000000000.log --print-data-log"
```
**output**
```
Dumping /var/lib/kafka/data/demo-profiles-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 1 lastSequence: 1 producerId: 7005 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1796845159521 size: 75 magic: 2 compresscodec: none crc: 3909933431 isvalid: true
| offset: 1 CreateTime: 1796845159521 keySize: 5 valueSize: 2 sequence: 1 headerKeys: [] key: alice payload: v2
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: 2 lastSequence: 2 producerId: 7005 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 75 CreateTime: 1796845160556 size: 73 magic: 2 compresscodec: none crc: 1889827852 isvalid: true
| offset: 2 CreateTime: 1796845160556 keySize: 3 valueSize: 2 sequence: 2 headerKeys: [] key: bob payload: v1
baseOffset: 3 lastOffset: 3 count: 1 baseSequence: 0 lastSequence: 0 producerId: 7006 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 148 CreateTime: 1796845313138 size: 80 magic: 2 compresscodec: none crc: 1270185615 isvalid: true
| offset: 3 CreateTime: 1796845313138 keySize: 6 valueSize: 6 sequence: 0 headerKeys: [] key: marker payload: roll-1
```
## Step 6 — Roll another segment

```
Start-Sleep -Seconds 2
```

Then:

```
@('marker:roll-2') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --property parse.key=true --property key.separator=: --producer-property acks=all --sync
```
**AFter few seconds bob updates**
```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-profiles --partition 0 --offset earliest --timeout-ms 10000 --property print.key=true --property print.offset=true --property key.separator=:
```
**output**
```
Offset:1:alice:v2
Offset:3:marker:roll-1
Offset:4:bob:null
Offset:5:marker:roll-2
[2026-12-09 19:55:25,453] ERROR Error processing message, terminating consumer process:  (kafka.tools.ConsoleConsumer$)
org.apache.kafka.common.errors.TimeoutException
Processed a total of 4 messages
```
## Step 7 - Read again

Run the consumer snapshot command from Step 4.

Eventually, after compaction, Bob's old value should disappear. His tombstone may remain temporarily and is eligible for deletion after `delete.retention.ms`.

One nuance: the tombstone can be removed only in a later compaction pass, so don't expect it to disappear exactly 60 seconds after writing it.

## The key difference: Delete vs Compact

| Delete retention                   | Log compaction                           |
| ---------------------------------- | ---------------------------------------- |
| Removes old segments based on age  | Removes obsolete values for the same key |
| Doesn't care about message keys    | Keys are essential                       |
| Old records can disappear together | Latest value per key is preserved        |
| Example: event history expires     | Example: latest user profile             |

**Real-world use case:** Imagine a Kafka topic maintaining the latest profile state for millions of users. Instead of keeping every historical profile update forever, compaction can preserve the latest state for each user key.
- Logical deletion: A consumer reads bob:null and understands that Bob must be removed from its local state.
- Physical deletion: Kafka's background cleaner eventually removes the tombstone and obsolete records from the log segments.