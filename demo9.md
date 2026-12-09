**Kafka producer idempotence prevents duplicate records caused by producer retries. It does not prevent your application from intentionally sending the same business event twice.**

Let's go through it step by step using PowerShell.

## Step 1 — Create a fresh topic

Run this as a single line:

```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --create --topic demo-duplicates --partitions 1 --replication-factor 3
```
**output**
```
Created topic demo-duplicates.
```
What we're creating:

- One partition, so records get predictable sequential offsets.
- Three replicas, so the data is replicated across all three brokers.
- A fresh topic, so there are no old records to confuse the experiment.

## **Step 2 — Intentionally send the same event twice**

```
@('payment-42:charged','payment-42:charged') | docker compose exec -T tools kafka-console-producer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-duplicates --property parse.key=true --property key.separator=: --producer-property enable.idempotence=true --producer-property acks=all --sync
```

Let's understand the important options:

| Option                    | Meaning                                |
| ------------------------- | -------------------------------------- |
| `parse.key=true`          | Interpret input as key:value           |
| `key.separator=:`         | Colon separates key and value          |
| `enable.idempotence=true` | Deduplicate protocol-level retries     |
| `acks=all`                | Wait for required ISR acknowledgements |
| `--sync`                  | Send records synchronously             |

Your two input lines are:

```
payment-42:charged
payment-42:charged
```

Both are separate application-level send operations.

Even though their keys and values are identical, the producer sends both.

## **Step 3 — Read the records**

```
docker compose exec -T tools kafka-console-consumer --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --topic demo-duplicates --partition 0 --offset earliest --max-messages 2 --timeout-ms 15000 --property print.key=true --property print.offset=true
```

**output:**

```
Offset:0    payment-42    charged
Offset:1    payment-42    charged
Processed a total of 2 messages
```



Expected result

&#x20;Two records at two different offsets.



## **Step 4 — Why didn't idempotence remove the duplicate?**

Imagine your application does this:

```
producer.send("payments", key="payment-42", value="charged")producer.send("payments", key="payment-42", value="charged")
```

These are two separate send requests.

Kafka sees two legitimate producer sends. It has no way to know whether the application intended to charge the customer twice or accidentally repeated the business operation.

Producer idempotence handles a different situation:

```
Application sends record A
        |
        v
Producer sends it to Kafka
        |
        v
Kafka writes record A
        |
        v
Acknowledgement gets lost
        |
        v
Producer retries record A
```

With idempotence enabled, Kafka can recognize the retry using producer identity and sequence numbers, preventing that retry from creating another log record.

But it cannot identify two separate application sends as the same business operation.

## **Step 5 — How do real applications prevent duplicate payments?**

They use **business-level idempotency**, often with an idempotency key.

For example:

```
idempotency_key = payment-42
```

Before processing the payment, the application checks whether this operation has already been completed.

Conceptually:

```
Receive payment-42
       |
       v
Has payment-42 already been processed?
       |
    Yes|       No
       |        |
 Return result  Process payment
       |        |
       |        v
       |     Save payment-42
       |        |
       +--------+
```

In a real system, this check and the business operation must be protected by a database uniqueness constraint or transaction. A simple check-then-insert without atomicity can still race.

## **The three concepts to remember**

| Mechanism              | Prevents                                                                |
| ---------------------- | ----------------------------------------------------------------------- |
| Producer idempotence   | Duplicate log entries caused by producer protocol retries               |
| Business idempotency   | Repeating the same business operation, such as charging a payment twice |
| Consumer deduplication | Processing the same event more than once                                |

**Interview takeaway:** Kafka producer idempotence provides exactly-once writes within its supported producer session/retry semantics. It does not guarantee that a business operation happens exactly once across your application, database, and external services.

Once you run the consumer, share the output. We can then connect this demo to the classic consumer crash-after-DB-commit scenario.


| Guarantee	            |                What the application must do                                                                               |
|-----------------------|---------------------------------------------------------------------------------------------------------------------------|
|At most once	        | Advancing a committed position before completing processing risks loss if the process crashes.                            |
|At least once	        | Process before committing. A crash between processing and commit can replay a record; make external effects idempotent.   |
|Kafka transactions     |	Use a transactional producer to atomically write output records and consumed offsets. Downstream consumers use read_committed to hide aborted transaction records. Merely setting transactional.id is not a complete transaction program.|
|External payments / DB writes | Kafka transactions do not atomically include arbitrary external side effects. Use business event IDs, deduplication, or a coordinated design such as an outbox. |