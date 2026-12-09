# ** Make lag grow, drain it, then replay**

All commands below are single-line PowerShell commands. Run them from the folder containing compose.yaml.

## **Step 1 — Create topic and seed one record**

**Terminal A · Create topic**

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-lag --partitions 1 --replication-factor 3
```

### Output
Created topic demo-lag.

**Terminal A · Produce the seed record**

```
@('seed') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-lag --producer-property acks=all --sync
```

Expected record:

```
seed
```

## **Step 2 — Establish and commit a group position**

**Terminal A · Start a finite consumer**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-lag --group demo-lag-workers --from-beginning --max-messages 1 --timeout-ms 15000 --consumer-property enable.auto.commit=true --consumer-property auto.commit.interval.ms=1000 --consumer-property max.poll.records=1 --property print.offset=true
```

Expected output:

```
Offset:0        seed
Processed a total of 1 messages
```

**Terminal A · Inspect the group**

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-lag-workers
```

Expected values, once the offset has been committed:


Consumer group 'demo-lag-workers' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
demo-lag-workers demo-lag        0          1               1               0   

The consumer may no longer be active. That's okay. Its committed offset remains.

**Important:** Auto-commit is time-based, so don't assume the offset is committed just because the record appeared. If the output doesn't show offset `1`, wait briefly and inspect again. If it still doesn't, tell me what you see rather than proceeding with incorrect assumptions.

## **Step 3 — Append ten records while the consumer is stopped**

**Terminal A · Produce ten backlog records**

```
1..10 | ForEach-Object { "backlog-$_" } | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-lag --producer-property acks=all --sync
```

This PowerShell expression generates:

```
backlog-1
backlog-2
backlog-3
...
backlog-10
```

**Terminal A · Inspect lag again**

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-lag-workers
```

Expected:

| CURRENT-OFFSET | LOG-END-OFFSET | LAG |
| -------------- | -------------- | --- |
| 1              | 11             | 10  |

Consumer group 'demo-lag-workers' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
demo-lag-workers demo-lag        0          1               11              10              -               -               -

**Understand:** The group has processed up to offset 0. Ten records are waiting for it.

## **Step 4 — Restart the same group and drain the backlog**

**Terminal A · Start the consumer again**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-lag --group demo-lag-workers --from-beginning --max-messages 10 --timeout-ms 15000 --consumer-property enable.auto.commit=true --consumer-property auto.commit.interval.ms=1000 --consumer-property max.poll.records=1 --property print.offset=true
```

Expected records:

```
Offset:1        backlog-1
Offset:2        backlog-2
Offset:3        backlog-3
Offset:4        backlog-4
Offset:5        backlog-5
Offset:6        backlog-6
Offset:7        backlog-7
Offset:8        backlog-8
Offset:9        backlog-9
Offset:10       backlog-10
Processed a total of 10 messages
```

Notice that `seed` is not printed again.

Why? Because the group already has a committed offset of `1`. That position takes precedence over `--from-beginning`.

**Terminal A · Inspect the group again**

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-lag-workers
```

Expected:

| CURRENT-OFFSET | LOG-END-OFFSET | LAG |
| -------------- | -------------- | --- |
| 11             | 11             | 0   |

Consumer group 'demo-lag-workers' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
demo-lag-workers demo-lag        0          11              11              0               -               -               -

## **Step 5 — Preview an offset reset**

The consumer must be stopped before resetting the group.

**Terminal A · Dry run**

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --group demo-lag-workers --topic demo-lag --reset-offsets --to-earliest --dry-run
```

This previews the change. It does not modify the committed offset.

**Output**
GROUP                          TOPIC                          PARTITION  NEW-OFFSET
demo-lag-workers               demo-lag                       0          0


```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-lag-workers
```
## Output
Consumer group 'demo-lag-workers' has no active members.

GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
demo-lag-workers demo-lag        0          11              11              0               -               -               -

## **Step 6 — Execute the reset**

**Terminal A · Apply the reset**

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --group demo-lag-workers --topic demo-lag --reset-offsets --to-earliest --execute
```

The group's starting position is now reset to the earliest available offset.
### Output
GROUP                          TOPIC                          PARTITION  NEW-OFFSET
demo-lag-workers               demo-lag                       0          0

```
 docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-lag-workers
```
Consumer group 'demo-lag-workers' has no active members.
### Output
GROUP            TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
demo-lag-workers demo-lag        0          0               11              11              -               -               -


## **Step 7 — Replay all eleven records**

**Terminal A · Start the consumer**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-lag --group demo-lag-workers --from-beginning --max-messages 11 --timeout-ms 15000 --consumer-property enable.auto.commit=true --consumer-property auto.commit.interval.ms=1000 --consumer-property max.poll.records=1 --property print.offset=true
```

Expected records:

```
Offset:0        seed
Offset:1        backlog-1
Offset:2        backlog-2
Offset:3        backlog-3
Offset:4        backlog-4
Offset:5        backlog-5
Offset:6        backlog-6
Offset:7        backlog-7
Offset:8        backlog-8
Offset:9        backlog-9
Offset:10       backlog-10
Processed a total of 11 messages
```


## **What you should understand after this exercise**

| Concept            | What you observed                               |
| ------------------ | ----------------------------------------------- |
| Log end offset     | How far records have been written               |
| Current offset     | The group's committed progress                  |
| Consumer lag       | Difference between log end and current offset   |
| `--from-beginning` | Used only when no valid committed offset exists |
| Offset reset       | Changes the group's reading position            |
| Replay             | Reads existing retained records again           |

**One important distinction:** Kafka offset reset does not delete or duplicate records in the topic. It changes the position from which that consumer group reads.
