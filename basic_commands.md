## create a fresh topic
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-log --partitions 1 --replication-factor 3
```
>> Created topic demo-log.


After creating the topic, inspect it:
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092 --describe --topic demo-log

```
### output:
Topic: demo-log 
TopicId: vHurOWuCSzqnzPnO9sSsFA 
PartitionCount: 1       
ReplicationFactor: 3    
Configs: min.insync.replicas=2,unclean.leader.election.enable=false
Topic: demo-log Partition: 0    
Leader: 1       
Replicas: 1,2,3 
Isr: 1,2,3

Understand these three fields:
- Leader: Broker currently responsible for handling writes.
- Replicas: All brokers assigned a copy of this partition.
- ISR: In-Sync Replicas - replicas sufficiently caught up with the leader.

## send three records

```
@('created','paid','shipped') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-log --producer-property acks=all --sync
```
### explanation

What does this do?
- @(...) creates an array of three strings.
- | pipes each string into the next command.
- kafka-console-producer publishes each line as a separate Kafka message.
- acks=all asks Kafka to acknowledge after all required in-sync replicas have received the record.
- --sync makes the console producer send synchronously.

## Verify that messages were published

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092 --topic demo-log --from-beginning --max-messages 3
```
### output
 3
created
paid
shipped
Processed a total of 3 messages

### explanation

It:
- Connects to Kafka.
- Reads from the beginning of the topic.
- Reads up to 3 messages.
- Prints message values.

#### You're now producing and consuming actual Kafka messages! 


## or we can read in this way

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-log --partition 0 --offset earliest --max-messages 3 --timeout-ms 15000 --property print.partition=true --property print.offset=true
```
### output

Partition:0     Offset:0        created
Partition:0     Offset:1        paid
Partition:0     Offset:2        shipped
Processed a total of 3 messages

### explanation

Let's understand the additional arguments.
    Argument	                Meaning
--partition 0	         Consume specifically from partition 0
--offset earliest	     Start reading from the earliest available offset
--max-messages 3	     Stop after consuming 3 messages
--timeout-ms 15000	     Stop waiting after 15 seconds if no messages arrive
print.partition=true	  Print the partition number
print.offset=true	      Print the offset of each message
