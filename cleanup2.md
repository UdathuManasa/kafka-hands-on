# Step : Find the existing topics created under kafka cluster
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --list
```
**Outputs**
```
__consumer_offsets
demo-crash
demo-duplicates
demo-durability
demo-failover
demo-groups
demo-keys
demo-lag
demo-log
demo-profiles
demo-retention
```
# Delete demo-lag
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092  --delete  --topic demo-lag
```
**After deletion**
```
docker compose exec -T tools kafka-topics --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --list
```
**Outputs**
```
__consumer_offsets
demo-crash
demo-duplicates
demo-durability
demo-failover
demo-groups
demo-keys
demo-log
demo-profiles
demo-retention
```
# Step : Deleting all the topics
```
$topics = docker compose exec -T tools kafka-topics `
  --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 `
  --list

foreach ($topic in $topics) {
    $topic = $topic.Trim()

    if ($topic -ne "") {
        Write-Host "Deleting topic: $topic"

        docker compose exec -T tools kafka-topics `
          --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 `
          --delete `
          --topic $topic
    }
}
```
**output**
```
Deleting topic: __consumer_offsets
Deleting topic: demo-crash
Deleting topic: demo-duplicates
Deleting topic: demo-durability
Deleting topic: demo-failover
Deleting topic: demo-groups
Deleting topic: demo-keys
Deleting topic: demo-log
Deleting topic: demo-profiles
Deleting topic: demo-retention
```

# Step : Deleting the entire cluster
```
docker compose down --volumes

```

**output**

```
[+] down 8/8
 ✔ Container kafka-classroom-tools-1    Removed                                                                     3.3s
 ✔ Container kafka-classroom-broker-2-1 Removed                                                                     3.6s
 ✔ Container kafka-classroom-broker-3-1 Removed                                                                     1.4s
 ✔ Container kafka-classroom-broker-1-1 Removed                                                                     1.4s
 ✔ Volume kafka-classroom_broker-2-data Removed                                                                     0.0s
 ✔ Volume kafka-classroom_broker-3-data Removed                                                                     0.0s
 ✔ Volume kafka-classroom_broker-1-data Removed                                                                     0.0s
 ✔ Network kafka-classroom_default      Removed                                                                     0.3s

```
# This is will create again if we up the server