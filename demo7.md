**Kafka retention is independent of whether consumers have read or committed records.** Records can expire even if a consumer group still needs them.

## Step 1 - Create a short-retention topic

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-retention --partitions 1 --replication-factor 3 --config cleanup.policy=delete --config retention.ms=10000 --config segment.ms=1000 --config file.delete.delay.ms=1000
```

What these configurations mean:

| Configuration               | Meaning                                                          |
| --------------------------- | ---------------------------------------------------------------- |
| `cleanup.policy=delete`     | Delete old log segments based on retention                       |
| `retention.ms=10000`        | Retain eligible data for approximately 10 seconds                |
| `segment.ms=1000`           | Roll the active segment after approximately 1 second             |
| `file.delete.delay.ms=1000` | Delay physical file deletion after cleanup marks it for deletion |

**Important:** `retention.ms` is not an exact per-message expiry timer. Kafka deletes eligible segments, not individual records.

## Step 2 — Append the first record

```
@('expires-soon') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-retention --producer-property acks=all --sync
```

We have now written:

```
Offset 0 → expires-soon
```
****
```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092 --topic demo-retention --partition 0 --offset earliest --max-messages 1 --timeout-ms 15000
```
**Output**
```
expires-soon
Processed a total of 1 messages
```
**After Few seconds**
```
Processed a total of 0 messages
```

## Step 3 — Wait and append another record

Wait two seconds:

```
Start-Sleep -Seconds 2
```

Append the second record:

```
@('roll-marker') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-retention --producer-property acks=all --sync
```

Conceptually:

```
Segment 0:
  Offset 0 → expires-soon

Segment 1:
  Offset 1 → roll-marker
```

The second append helps trigger a segment roll, making the first segment eligible for retention cleanup once it becomes old enough.

## Step 4 — Check the earliest retained offset

First, run this command:

```
docker compose exec -T tools kafka-get-offsets --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-retention --time -2
```

Initially, you should see something like:

```
demo-retention:0:0
```

Here:

- `demo-retention` = topic
- `0` = partition
- `0` = earliest available offset

**As we inserted two**
```
demo-retention:0:2
```

| Observation         |	Meaning                                                       |
| demo-retention:0:1  |	Earliest retained offset is 1. Offset 0 is gone.              |
| demo-retention:0:2  |	Earliest retained offset is 2. Both offsets 0 and 1 are gone  |

Now poll every two seconds for up to one minute:

```
1..30 | ForEach-Object { $result = docker compose exec -T tools kafka-get-offsets --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-retention --time -2; $result; if ($result -match 'demo-retention:0:([1-9]\d*)') { break }; Start-Sleep -Seconds 2 }
```

Expected observation

Eventually, the earliest offset should advance:

```
demo-retention:0:2
```

That means offset `0` is no longer available for reading.

If it remains `0`, don't assume cleanup failed immediately. We'll inspect the topic configuration and broker logs.

## Step 5 — Understand what happened

**Before retention cleanup**

Offset 0

expires-soon

Offset 1

roll-marker

**After retention cleanup**

Offset 0

Deleted

Offset 1

May still be available

Illustrative state. Actual segment deletion depends on segment boundaries and cleanup timing.

### The important interview concept

Imagine a consumer group has committed offset `0`, but it was offline for several hours.

Meanwhile, Kafka's retention policy deletes the segment containing offset `0`.

When that consumer returns, its committed offset does not preserve the record. Kafka cannot replay data that has already been deleted.

**Consumer offsets and Kafka data retention are independent mechanisms.**
**The earliest retained offset eventually becomes greater than 0. Cleanup runs in the background on segments; retention.ms is not an exact per-record timer. If all attempts report 0, inspect the topic configuration and broker logs rather than claiming that retention completed.**

```
docker compose exec broker-1 bash -c "ls -lah /var/lib/kafka/data/demo-retention-0"
```
**Output**
```
total 20K
drwxr-xr-x  2 appuser appuser 4.0K Dec  9 19:09 .
drwxrwxr-x 65 appuser root    4.0K Dec  9 19:20 ..
-rw-r--r--  1 appuser appuser    0 Dec  9 19:09 00000000000000000002.log
-rw-r--r--  1 appuser appuser  194 Dec  9 19:09 00000000000000000002.snapshot
-rw-r--r--  1 appuser appuser  10M Dec  9 19:09 00000000000000000002.timeindex
-rw-r--r--  1 appuser appuser    8 Dec  9 19:09 leader-epoch-checkpoint
-rw-r--r--  1 appuser appuser   43 Dec  9 18:43 partition.metadata
```
Check the Data
```
docker compose exec broker-1 bash -c "kafka-dump-log --files /var/lib/kafka/data/demo-retention-0/00000000000000000002.log --print-data-log"
```
**Output**
```
Dumping /var/lib/kafka/data/demo-retention-0/00000000000000000002.log
Log starting offset: 2
```