# Webhook Ingestion Design: 1 TB per Day

Numbers marked **(A)** are assumptions. They are not measured.

## 1. Problem and assumptions

Many senders send us small events (webhooks). We must:

- take in 1 TB of events per day
- not process the same event twice when a sender retries
- keep every event safe, even if downstream services crash

If a sender does not get our 200, it sends the event again. This can happen even when we saved the event, because our 200 can get lost. After we reply 200, the sender will usually not send it again. From then on, losing the event is our fault.

**Same event** means same sender and same event ID. Two senders can use the same ID, so the ID alone is not enough.

**Our promise:** we give every event to downstream at least once, always with the same ID. We cannot promise exactly once for actions outside our system.

Assumptions:

- An average event is 1 KB **(A)**.
- Senders retry for up to 3 days **(A)**. Some retry for less time, and some do not retry at all.

## 2. Scale numbers

| Item | Number | How |
|---|---|---|
| Data rate | about 11.6 MB/sec | 1 TB / 86,400 sec |
| Events per day | about 1 billion | 1 KB per event **(A)** |
| Average rate | about 12,000 events/sec | 1 billion / 86,400 |
| Peak rate | about 60,000 events/sec | 5x average **(A)** |
| Kafka partitions | 100 | our choice |
| Rate per partition | about 116 events/sec | average rate / 100 |
| S3 files per day | about 144,000 | each partition closes a file every 60 sec |
| Events per file | about 7,000 | 116 x 60 |
| Kafka disk | about 9 TB | 1 TB x 3 days x 3 copies |
| ID storage | about 1.4 TB | 1 billion x 200 bytes **(A)** x 7 days |

**Why IDs are kept for 7 days:** 3 days of sender retry **(A)** + 3 days of Kafka retention + 1 day of maximum wait in the S3 backup.

## 3. Final flow

```mermaid
flowchart TD
    S[Senders] -->|event| R[Receiver<br/>checks signature]
    R -->|normal path| K[Kafka<br/>3 copies in 3 zones]
    R -->|Kafka is failing| B[S3 backup folder]
    B --> J[Backup job]
    J -->|puts events back| K
    K --> W[Worker<br/>makes batches, removes duplicates]
    W <-->|event IDs and file rows| D[(DynamoDB)]
    W -->|one file per batch| F[S3 event files]
    W -->|bad events| Q[S3 dead letter folder]
    Q -->|replay after fix| K
    F -->|only files marked done| C[Downstream services]
```

DynamoDB stores the event IDs, one row per file, and the try count of each batch.

## 4. Journey of one event

1. The sender sends an event. The receiver checks the signature. A fake sender gets 401 and nothing is saved.
2. If the event has no ID, the receiver uses a hash of the body as the ID.
3. The receiver writes the event to Kafka. The key is sender + event ID, so all copies of an event go to the same partition.
4. The receiver replies 200 only after at least 2 brokers have the event. It waits at most 2 seconds. If Kafka does not confirm, it uses the S3 backup (section 6).
5. The worker reads events from one partition and makes a batch. The batch closes at 10,000 events or after 60 seconds.
6. The worker saves a file row in DynamoDB: topic, partition, start offset, end offset, status `writing`. Every batch gets a row before its file is written.
7. The worker checks the IDs and skips duplicates.
8. The worker writes one S3 file. The name is topic + partition + start and end offset. Then it sets the row to `done`.
9. The worker saves the IDs in DynamoDB with their position (topic, partition, offset).
10. The worker commits the Kafka offset. Only then does it start checking the next batch.
11. Downstream services read only files marked `done`.

## 5. Duplicates and crashes

### How duplicates are found

- **Inside one batch:** the worker keeps a hashset of IDs in memory. The second copy is skipped.
- **Across batches:** the worker looks up the ID in DynamoDB.
  - Not found: it is a new event. Keep it.
  - Found with the **same** position: the worker is retrying its own batch. Keep it.
  - Found with a **different** position: it is a real duplicate. Skip it.
- **Events without an ID:** two real events can have the same body, so we do not drop the second one. We mark it "maybe duplicate" and give it its own ID: hash + partition + offset.

The position check matters. Without it, a retry would see its own IDs, treat them as duplicates, and replace a good file with a smaller one. That would lose data.

### Why a retry makes the same file

A decision based on time cannot be repeated. After a crash, more events may have arrived. So the worker saves the end offset before it writes the file. The retry reads that row and closes at the same offset. It writes the same events to the same file name.

The row is saved only if it does not exist. If two workers handle the same batch, the first row wins and both use it.

### What happens in each crash case

| Crash point | What happens next |
|---|---|
| Receiver: after Kafka saved, before the 200 | Sender retries. Worker skips the copy. |
| Worker: before the file row | Nothing was saved. It starts again from the last committed offset. |
| Worker: after the row, before the file | Retry closes at the same offset and writes the file. |
| Worker: after the file, before `done` | Retry writes the same file with the same name. |
| Worker: after `done`, before all IDs are saved | Retry finishes saving the IDs, then commits. |
| Worker: after the IDs, before the commit | The IDs have the same position, so nothing is skipped by mistake. It commits. |
| Backup job: after Kafka confirmed, before the delete | Events go to Kafka again. Worker skips the copies. |

Events without an ID are the exception. Their copies are kept and marked "maybe duplicate".

## 6. Failures

### Kafka

- **One broker dies:** nothing is lost. Another broker has the event.
- **Kafka is slow or down:** after 2 seconds the receiver uses the S3 backup. It groups events for about 100 ms, writes one file, then replies 200 to all of them. After a few failures it skips Kafka for some time and goes straight to S3.
- **Kafka is back:** the backup job puts the events into Kafka and deletes a backup file only after Kafka confirms. We get an alert if the job stops or files get old.
- **Kafka and S3 are both down:** the receiver replies 503 and the sender must retry.
- **More partitions are needed:** changing the count would send copies to different partitions. So we make a new topic with the version in its name, such as `events-v2`. We move all receivers first, read v1 until it is empty, then start the v2 worker.

Auto commit is off, so an offset is never committed before the S3 save. The start position is `earliest`, so a new worker does not skip events already in the topic.

### S3 or DynamoDB

The worker waits and events stay in Kafka for up to 3 days. Receivers still work. If a DynamoDB batch call handles only some items, the worker retries the rest until none are left.

Kafka deletes events after 3 days even if they were not saved. We get an alert when the oldest unsaved event is 2 hours old.

### Bad events

A bad event is one that crashes the worker. We already replied 200, so we cannot drop it.

1. The worker counts tries per batch in DynamoDB, because memory is lost in a crash.
2. After 3 failed tries, it goes one by one to find the bad event.
3. It saves the bad event in the S3 dead letter folder and sends an alert.
4. It commits the offset only after that save is confirmed.

The ID of a bad event is **not** saved as processed. If it were, the replay would look like a duplicate and be skipped forever. If S3 or DynamoDB is down, that does not count as a try.

### Downstream crashes

The service reads the file again, so it can see the same event twice. It must make its action safe to repeat. To charge a card, it sends sender + event ID as the idempotency key to the payment provider. Providers do not keep these keys forever, so the service also keeps its own record of charged IDs.

## 7. Choices and tradeoffs

| What I chose | Why | Downside |
|---|---|---|
| Reply 200 only after the event is saved | After a 200 the sender will not help us recover it | The sender waits a little longer |
| Kafka between receiver and worker | Events wait safely when S3 or the worker is down | One more system to run |
| 3 copies in 3 zones, `acks=all`, min in-sync replicas 2, unclean leader election off | One broker or zone can die without losing events | More disk. If 2 brokers are down, Kafka stops taking writes |
| S3 backup when Kafka fails | Some senders never retry, so a 503 can lose the event | An extra job to run and watch |
| Kafka key = sender + event ID | Copies go to one partition, so two workers do not race | Order per sender is lost |
| 100 fixed partitions | Room to grow without changing the count | Smaller files. Growing past this needs a new topic |
| Batches of 10,000 events or 60 seconds | One file per event would be 1 billion files per day | Events reach downstream up to about a minute later |
| File row saved before the file | A retry always closes at the same offset | Extra DynamoDB writes per file, and the worker depends on DynamoDB |
| DynamoDB for IDs | Confirmed writes are kept in several zones | Slower than Redis, and it is a large cost |
| Strongly consistent reads | A normal read can miss an ID we just wrote | Costs twice as much as a normal read |
| Worker stops when DynamoDB is down | A delay is easier to fix than duplicates | No new files until it is back |
| Dead letter folder in S3 | Bad events stay until someone fixes them | Someone must fix and replay them |

### Why I started with Redis and then removed it

I first chose Redis because it is fast. Then I found these problems:

- **It can lose recent writes when it switches to a replica.** The worker would not know, and duplicates would get through.
- **Fixing that needed three extra parts:** a check for a changed master, a refill of IDs from Kafka, and a rebuild from S3.
- **It needed a lot of memory.** With the 6 days I planned then, it was about 1.2 TB, or 2.4 TB with a replica.

The worker checks IDs in batches, so it does not need Redis speed. DynamoDB does not lose confirmed writes, so all three extra parts went away. The downside is that it is a little slower and we pay for every ID.

## 8. Cost

Prices are AWS on-demand list prices for us-east-1, looked up in December 2026. Check them again before using them for a budget.

| Item | How | Cost |
|---|---|---|
| DynamoDB writes | 1 billion per day x $0.625 per million | about $625 per day |
| DynamoDB reads | 1 billion per day x $0.125 per million | about $125 per day |
| DynamoDB storage | 1.4 TB x $0.25 per GB | about $350 per month |
| S3 file writes | 144,000 per day x $0.005 per 1,000 | about $0.72 per day |
| S3 storage | 1 TB x $0.023 per GB | about $23 per month for each day of data we keep |

- **DynamoDB is about $750 per day for reads and writes.** Batch calls do not make it cheaper, because we pay per item.
- **Batching saves a lot on S3.** One file per event would cost about $5,000 per day in S3 writes.
- **Not included:** Kafka servers, receiver and worker machines, and network. We also have not decided how long to keep the S3 event files.

Sources: [DynamoDB pricing](https://aws.amazon.com/dynamodb/pricing/), [S3 pricing](https://aws.amazon.com/s3/pricing/), [AWS cost example with S3 rates](https://docs.aws.amazon.com/solutions/latest/live-streaming-on-aws-with-amazon-s3/cost-example-1.html)

## 9. Known limits

- **Order is not guaranteed.** "Paid" can arrive before "created".
- **Long outages lose data.** If the worker, S3 or DynamoDB is down longer than Kafka retention (3 days), unsaved events are deleted.
- **Kafka and S3 down together can lose events.** We reply 503, and some senders stop retrying early or never retry.
- **Late copies are processed again.** This happens if a copy arrives after its ID has expired.
- **Events without an ID can be processed twice.** We cannot tell a retry from a real second event. Both are kept with different IDs, and the second is marked "maybe duplicate".
- **Downstream can still act twice.** This happens if it crashes after the action but before recording it, and restarts after the provider's key has expired.
