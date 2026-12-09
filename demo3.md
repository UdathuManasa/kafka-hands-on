# One group shares. Another group replays.
## Let's create:
- One topic: demo-groups
- Three partitions (p0,p1,p2).
- Four consumers in one consumer group: demo-workers.
- One independent consumer in another group: demo-audit.
## Step 1: Create the topic
Open Terminal A and run:
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-groups --partitions 3 --replication-factor 3
```
### Output
Created topic demo-groups.
(This creates three partitions, each replicated across three brokers.)

## Step 2: Start the first consumer
Open Terminal B and run:
```
docker compose exec tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-groups --group demo-workers --from-beginning --consumer-property enable.auto.commit=true --consumer-property auto.commit.interval.ms=1000 --consumer-property max.poll.records=1 --consumer-property client.id=worker-b --property print.key=true --property print.partition=true --property print.offset=true
```

### Let's understand the new arguments.
Argument	                     Meaning
--group demo-workers	    Consumer joins this group
--from-beginning	        Start from earliest available offset if no committed offset exists
enable.auto.commit=true	    Automatically commit offsets
auto.commit.interval.ms=1000	Commit periodically, approximately every second
max.poll.records=1	        Return at most one record per poll
client.id=worker-b	        Identifies this consumer in monitoring

Important: client.id is just an identifier. The consumer group membership is managed separately.


#### What happens when only worker-b joins?
There are three partitions and one consumer.
Therefore, worker-b gets all three partitions.

## Step 3: Add more consumers
Open Terminal C, then D, then E.

Use the same command, changing only the client ID:
Terminal	Client ID
B	        worker-b
C	        worker-c
D	        worker-d
E	        worker-e

Each consumer joins the same group: demo-workers.

#### What happens?

##### Every time a new consumer joins, Kafka may trigger a rebalance.

A rebalance means Kafka redistributes partition ownership among the consumers in the group.

### Expected partition distribution
Active consumers	Expected assignment
1	                3 + 0 + 0
2	                2 + 1
3	                1 + 1 + 1
4	                1 + 1 + 1 + 0

## Step 4: Inspect consumer assignments

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-workers --members --verbose
```

### Output
GROUP           CONSUMER-ID                                   HOST            CLIENT-ID       #PARTITIONS     ASSIGNMENT
demo-workers    worker-b-bf97f69b-1775-477a-a7fb-d0af25413695 /172.18.0.4     worker-b        1               demo-groups(0)
demo-workers    worker-c-057fdeda-d827-449c-948a-8f0b5861ce7b /172.18.0.4     worker-c        1               demo-groups(1)
demo-workers    worker-e-e558d472-1229-485c-a8f1-baf03d088312 /172.18.0.4     worker-e        0               -
demo-workers    worker-d-18dff221-fece-4ba1-ba8e-a92b27674e24 /172.18.0.4     worker-d        1               demo-groups(2)

This shows:
- Consumer IDs.
- Client IDs.
- Host information.
- Assigned partitions.

## Inspect the group state

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-workers --state
```
### Output
GROUP                     COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE           #MEMBERS
demo-workers              broker-2:9092 (2)         range                Stable          4


Wait until the group is stable before moving to the next step.

Repeat these two commands after each consumer joins.

Why are we doing this?

You will discover that having more consumers doesn't always mean more parallelism.

You have only three partitions. Therefore, the fourth consumer has nothing to consume.

This is a fundamental Kafka scaling limitation.

## Step 5: Produce messages

Once all four consumers are running and the group is stable, return to Terminal A.

```
1..12 | ForEach-Object { "order-$($_):created" } | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-groups --property parse.key=true --property key.separator=: --producer-property acks=all --sync
```

This sends 12 keyed messages:
```
order-1:created
order-2:created
...
order-12:created
```

### worker-b

Partition:0     Offset:0        order-2 created
Partition:0     Offset:1        order-3 created
Partition:0     Offset:2        order-6 created
Partition:0     Offset:3        order-10        created
Partition:0     Offset:4        order-11        created

### worker-c

Partition:1     Offset:0        order-1 created
Partition:1     Offset:1        order-7 created
Partition:1     Offset:2        order-9 created
Partition:1     Offset:3        order-12        created

### worker-d

Partition:2     Offset:0        order-4 created
Partition:2     Offset:1        order-5 created
Partition:2     Offset:2        order-8 created


## Step 6: Trigger a consumer failure/departure

Now let's simulate a consumer leaving.
1. Check Terminal A's assignment output.
2. Find a consumer that owns one partition.
3. Go to its terminal (B, C, D or E).
4. Press Ctrl + C.
5. Return to Terminal A.
6. Run both monitoring commands again.
Kafka will rebalance the group.

Now the remaining three consumers should each receive one partition.

This demonstrates consumer group fault handling and rebalancing.


```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-workers --state
```

GROUP                     COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE           #MEMBERS
demo-workers              broker-2:9092 (2)         range                Stable          3

```
docker compose exec -T tools kafka-consumer-groups --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --group demo-workers --members --verbose
```

GROUP           CONSUMER-ID                                   HOST            CLIENT-ID       #PARTITIONS     ASSIGNMENT
demo-workers    worker-b-bf97f69b-1775-477a-a7fb-d0af25413695 /172.18.0.4     worker-b        1               demo-groups(0)
demo-workers    worker-e-e558d472-1229-485c-a8f1-baf03d088312 /172.18.0.4     worker-e        1               demo-groups(2)
demo-workers    worker-d-18dff221-fece-4ba1-ba8e-a92b27674e24 /172.18.0.4     worker-d        1               demo-groups(1)

## Step 7: Create an independent audit consumer group

```
docker compose exec tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-groups --group demo-audit --from-beginning --consumer-property enable.auto.commit=true --consumer-property auto.commit.interval.ms=1000 --consumer-property max.poll.records=1 --property print.key=true --property print.partition=true --property print.offset=true
```

### Output

Partition:2     Offset:0        order-4 created
Partition:2     Offset:1        order-5 created
Partition:2     Offset:2        order-8 created
Partition:0     Offset:0        order-2 created
Partition:0     Offset:1        order-3 created
Partition:0     Offset:2        order-6 created
Partition:0     Offset:3        order-10        created
Partition:0     Offset:4        order-11        created
Partition:1     Offset:0        order-1 created
Partition:1     Offset:1        order-7 created
Partition:1     Offset:2        order-9 created
Partition:1     Offset:3        order-12        created

Your audit consumer reads the same topic independently.
The audit group does not steal partitions from demo-workers.

This means:
- demo-workers can process orders.
- demo-audit can independently audit the same events.
- Both groups can read the same retained messages.
- Their consumption progress is independent.
This is how Kafka supports multiple independent applications consuming the same event stream.