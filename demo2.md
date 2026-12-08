## Step 1: Create a topic with three partitions

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-keys --partitions 3 --replication-factor 3
```

### Output 
Created topic demo-keys.

## Step 2: Send keyed events

```
@('order-1:created','order-2:created','order-1:paid','order-2:paid','order-1:shipped','order-2:shipped') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-keys --property parse.key=true --property key.separator=: --producer-property acks=all --producer-property enable.idempotence=true --sync
```

### Explanation

#### A. parse.key=true

This tells Kafka's console producer to interpret the input as a key-value pair.

#### B. key.separator=:

The colon separates the key and message value.

For example:

``` order-1:created ```

Kafka interprets it as:
Field	Value
Key	    order-1
Value	created

#### C. enable.idempotence=true

Enables producer idempotence, which helps prevent duplicate writes caused by producer retries under supported conditions.

#### D. acks=all

Requests acknowledgment from all currently required in-sync replicas, subject to the topic's minimum ISR configuration.

#### E. --sync

Makes the console producer send records synchronously.

#### What happens internally?

When Kafka receives a message with a key, the default partitioner uses the serialized key to determine its partition.

Conceptually:

##### Partition = hash(key) \bmod 3

Partition 0
order-1
created → paid → shipped


Partition 1
order-2
created → paid → shipped


Partition 2

No messages in this illustrative example

Illustrative placement only. Actual partition assignment depends on the key hash.

## Step 3: Consume and inspect all six messages

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-keys --from-beginning --max-messages 6 --timeout-ms 15000 --property print.key=true --property print.partition=true --property print.offset=true
```
### Output

Partition:1     Offset:0        order-1 created
Partition:1     Offset:1        order-1 paid
Partition:1     Offset:2        order-1 shipped
Partition:0     Offset:0        order-2 created
Partition:0     Offset:1        order-2 paid
Partition:0     Offset:2        order-2 shipped
Processed a total of 6 messages


### explanation

The exact partition numbers and interleaving may differ.

The output shows three things:

Information	            What it tells you
Key	                Which order the event belongs to
Partition	        Where Kafka stored the event
Offset	            Position of the event within that partition

#### There are three important takeaways:
1. Same key → same partition (with the default keyed partitioner and unchanged partition count).
2. Same partition → ordering is maintained.
3. Different partitions → no guaranteed global ordering.

#### Real-world example: Imagine an e-commerce system processing 10,000 orders.

You use orderId as the Kafka message key.

This ensures all events for an individual order go to the same partition, allowing consumers to process that order's events in order.