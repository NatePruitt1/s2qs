# S²QS: Super Simple Queue Service

A single-node, in-memory message queue written in Go and modelled on Amazon SQS.
It supports visibility timeouts, delayed delivery, message retention, dead-letter
queues and long polling, all over a small HTTP API.

**25,000 messages/s end to end (75,000 HTTP requests/s) with an e2e p99 under 40 ms**
on a single queue, with every message delivered and deleted. See [Benchmarks](#benchmarks).

**Status:** core queue semantics, long polling, and the benchmarks are complete. In progress:
Moving the public API out of internal/, a write-ahead log for durability, and multi-lock
implementations to decouple latency from single core performance.

## Features

- **Push, pop and delete** over HTTP, with JSON message bodies
- **Long polling**: a pop waits up to `poll_time` for a message instead of returning straight away
- **Visibility timeout**: a popped message is hidden, and is delivered again if it isn't deleted in time
- **Delete handles**: deleting a message requires a handle issued with that delivery, so a consumer can't delete a message it no longer owns
- **Delayed delivery**: new messages can be held back for `delay_time` before they become available
- **Retention**: messages expire after `retention_time`
- **Dead-letter queue**: a message delivered more than `dlq_retries` times is moved to another queue
- **YAML configuration** for any number of queues
- **Go client** (`internal/client.go`)

**Planned:** `GET /get/{id}/{mid}` (look up a message without popping it) and reading from the DLQ.

## Quick start

Requires Go 1.27 or later.

```bash
go run ./cmd/simple_server        # reads ./simple.yaml, listens on localhost:8080
```

In another terminal:

```bash
# Push a message to queue 0
curl -X POST localhost:8080/push/0 -d '{"hello":"world"}'

# Pop it. The response includes its id and delete_handle.
curl localhost:8080/pop/0

# Delete it, using the id and delete_handle from the pop response
curl -X DELETE localhost:8080/del/0/<id> -H "X-Delete-Handle: <delete_handle>"
```

## API

| Method | Path | Request | Success | Errors |
|---|---|---|---|---|
| `POST` | `/push/{queue}` | One JSON value as the body | `202 Accepted` | `400` invalid or multiple JSON values, `404` no such queue, `500` push failed |
| `GET` | `/pop/{queue}` | none | `202 Accepted` with the message as JSON | `404` no message arrived within `poll_time`, or no such queue |
| `DELETE` | `/del/{queue}/{id}` | `X-Delete-Handle` header | `204 No Content` | `401` missing or malformed handle, `404` message not found, already deleted, or handle doesn't match |

<!-- TODO: pop returning 202 rather than 200 is unusual. Consider changing it to 200 before publishing. -->

Example pop response:

```json
{
  "id": 42,
  "data": { "hello": "world" },
  "creation": "2026-12-14T18:37:43.534340014-08:00",
  "expire": "2026-12-29T18:37:43.534340014-08:00",
  "sent_count": 0,
  "deleted": false,
  "delete_handle": "hp8D4rgqM0m9x7ha..."
}
```

`sent_count` is how many times the message has been delivered before. The delete
handle changes with every delivery, so a handle from an earlier delivery no longer works.

## Configuration

The server reads `simple.yaml`:

```yaml
listen: "localhost:8080"
queues:
  - queue_id: 0
    in_flight_time: "30s"     # visibility timeout after a pop
    delay_time: "0s"          # delay before a new message can be popped
    retention_time: "360h"    # messages expire after this long
    poll_time: "30s"          # longest a pop waits for a message
    dlq_retries: 1            # redeliveries before a message goes to the DLQ
    use_dlq: true
    dlq_id: 1                 # queue that receives dead letters
  - queue_id: 1
    # ...
```

Durations use Go syntax (`500ms`, `30s`, `2h`). Queue IDs must be unique, and
`dlq_id` must name a queue in the same file.

## How it works

### Message lifecycle

```mermaid
stateDiagram-v2
    [*] --> Delayed: push (delay_time > 0)
    [*] --> Ready: push
    Delayed --> Ready: delay ends
    Ready --> Hidden: pop
    Hidden --> [*]: delete
    Hidden --> Ready: visibility timeout ends
    Hidden --> DLQ: delivered more than dlq_retries times
    Ready --> [*]: expires
    Delayed --> [*]: expires
    Hidden --> [*]: expires
```

### Data structures

Each queue holds:

- a **map** from message ID to message, the single record of every live message
- a **FIFO slice** of ready messages
- three **min-heaps**, built on `container/heap`, each sorted by its own time:
  - delayed messages, by when they become ready
  - hidden messages, by when their visibility timeout ends
  - all messages, by when they expire

Every live message is in exactly one of ready, delayed or hidden, and also in the expiry heap.

### Moving messages between states

Every state change except delete and expiry happens to the message at the front of
its structure: pop takes the front of the ready list, and the reaper takes the tops of
the delayed and hidden heaps once they are due. A message is only added to a new
structure after it has been removed from the old one.

Delete and expiry can affect a message anywhere in a heap. Rather than remove it from
the middle, the queue marks it deleted, removes it from the map and frees its payload.
The dead entry is discarded when it reaches the front of its structure. A dead message
can't come back, so a single `Deleted` check is enough when one is found. This partial-lazy
deletion allows us to combine the ease of lazy deletion with the determinism of synchronous
deletion, gaining benefits from both.

The expiry heap can hold dead messages for up to `retention_time`, so it is compacted
periodically.


### Concurrency

- Each queue has one mutex. Push, pop, delete and the reaper all take it, and nothing
  blocks while holding it.
- A **reaper** goroutine runs every 250 ms. It expires messages, redelivers messages
  whose visibility timeout has ended, sends messages to the DLQ, and releases delayed
  messages.
- **Long polling** uses a channel with room for one wake-up signal. Making a message ready
  sends a signal without blocking, and signals sent while one is already waiting are
  dropped. A woken consumer that finds more messages behind the one it took sends the
  signal again, so each waiting consumer is woken in turn. A consumer that wakes and finds
  nothing waits again until its `poll_time` runs out.

### Delivery guarantees

- **At-least-once.** A message that isn't deleted within its visibility timeout is
  delivered again, so consumers must handle duplicates.
- **Roughly FIFO.** Messages are delivered in arrival order, but a redelivered message
  goes to the back of the ready queue.
- **In memory only.** Every message is lost when the server restarts.

## Benchmarks

### Method

- [`fixed-rate-load-test.js`](fixed-rate-load-test.js) (k6). Producers push at a fixed
  rate whatever the server's latency, so slowdowns aren't hidden by the load generator
  backing off. Each rate runs for 60 s with a 20 s gap. 200 consumers pop and delete as
  fast as they can.
- A fresh server for every run.
- Each message is about 35 bytes.

### Setup

- AMD Ryzen 5 7600X (6 cores / 12 threads), Go 1.27.4, k6 v2.3.0
- k6 and the server on the same machine over loopback
- One queue
- Server request logging **on**

<!-- TODO: rerun with request logging off and update this list and the table. -->

### Results

Latencies are in milliseconds. End-to-end time is measured with a 1 ms clock, so
values below 1 ms show as <1. Three runs on the rates of 5,000, 10,000, and 20,000 msgs/s 
on the aforementioned setup. Ranges show the lowest and highest value across the three runs.

**Throughput**

| Target rate (msgs/s) | Actual rate (msgs/s) | Dropped |
|---|---|---|
| 5,000 | 5,000 | 21–28 |
| 10,000 | 10,000 | 0–11 |
| 20,000 | 19,919–19,995 | 312–4,889 |

**Request latency (ms)**

| Rate (msgs/s) | Push p50 | Push p95 | Push p99 | Delete p95 | Delete p99 |
|---|---|---|---|---|---|
| 5,000 | 0.06 | 0.17 | 0.40–0.51 | 0.11–0.12 | 0.24–0.27 |
| 10,000 | 0.07 | 0.14 | 1.36–1.56 | 0.13 | 0.73–0.83 |
| 20,000 | 0.18–0.19 | 2.13–3.01 | 6.36–8.10 | 1.35–1.77 | 4.09–5.16 |

**End-to-end time in the queue (ms)**

| Rate (msgs/s) | p50 | p95 | p99 |
|---|---|---|---|
| 5,000 | <1 | 1 | 1 |
| 10,000 | <1 | 1 | 1–2 |
| 20,000 | <1 | 2–3 | 7–10 |

Every message pushed was delivered and deleted, with no failed requests and no
redeliveries. "Dropped" counts pushes k6 couldn't start on schedule.

### Saturation

Three runs on the rates of 25,000, 30,000, 35,000 and 40,000 msgs/s on the same setup.
Latencies are in milliseconds. Ranges show the lowest and highest value across the three runs.

**Throughput**

| Target rate (msgs/s) | Actual rate (msgs/s) | Dropped |
|---|---|---|
| 25,000 | 24,867–24,907 | 5,565–7,991 |
| 30,000 | 29,637–29,717 | 17,029–21,772 |
| 35,000 | 34,284–34,370 | 37,836–43,038 |
| 40,000 | 38,695–38,776 | 73,528–78,496 |

**Request latency (ms)**

| Rate (msgs/s) | Push p50 | Push p95 | Push p99 | Delete p95 | Delete p99 |
|---|---|---|---|---|---|
| 25,000 | 1.51–1.77 | 11–12 | 18–19 | 6.18–6.25 | 11 |
| 30,000 | 4.35–4.43 | 13 | 20–21 | 7.39–7.58 | 13 |
| 35,000 | 4.75–4.85 | 18–20 | 34–39 | 7.64–7.72 | 15–16 |
| 40,000 | 5.36–5.42 | 32–34 | 57–62 | 8.19–8.22 | 19–20 |

**End-to-end time in the queue (ms)**

| Rate (msgs/s) | p50 | p95 | p99 |
|---|---|---|---|
| 25,000 | 2 | 27–28 | 37–39 |
| 30,000 | 470–1,359 | 1,510–3,463 | 1,585–3,675 |
| 35,000 | 9,409–10,819 | 15,233–16,889 | 15,580–17,274 |
| 40,000 | 21,159–23,095 | 26,793–27,736 | 26,964–27,871 |

At 40,000 msgs/s, 163,443–212,560 messages were still queued when each run ended.

Push latency stays reasonable even at 40,000 msgs/s, but from 30,000 msgs/s the
consumers can't keep up and messages wait seconds in the queue. Two things limit it:

- **One mutex per queue.** Every push, pop and delete is serialised, so a single queue
  can only use about one core.
- **The load generator shares the CPU.** k6 and the server compete for the same 12 threads.

No logging, multiple locks, and partitioning can bring these numbers down. 

### Reproduce

```bash
go run ./cmd/simple_server   # in one terminal, with request logging off
k6 run fixed-rate-load-test.js
k6 run -e RATES=20000,25000,30000 -e STAGE_DURATION=60s fixed-rate-load-test.js
```

## Debugging story: a deadlock under load

**Symptom.** In the first k6 load test, about 18 s into the run, the server stopped
completely for exactly 60 s, then handled about 20 requests and stopped again. That 60 s
time was suspiciously close to a timeout, like the k6 http timeout. 

**Evidence.** Counting push, pop and delete lines per second in the server log showed
producers pushing about 28,600 messages/s while consumers popped about 14,100/s. When it
stalled, the queue held 518,303 − 256,138 = 262,165 messages, which was close to the size
of the ready queue (which at the time did not grow or shrink) and the ReadyMessages channel
which was supposed to be acting like a counted semaphore. 

**Root cause.** Ready messages were counted with a buffered channel holding one token per
message. Pushing a message sent a token while holding the queue's mutex. When the channel
filled:

1. a producer held the mutex, blocked waiting for room in the channel
2. every consumer had already taken a token and was waiting for the mutex to pop, or was
   waiting for the mutex to delete
3. nothing could take a token, so nothing could release the mutex

It only recovered when k6 timed out a request and sent a new one that took a token.

**Fix.** The counting channel was replaced with a channel that holds a single wake-up
signal, sent without blocking, and each woken consumer passes the signal on when more
messages are ready. Nothing blocks while holding the mutex.

**Other bugs found along the way:**

- The message heap called `Push`/`Pop` directly instead of `heap.Push`/`heap.Pop`, so it
  behaved as a stack. `Peek` looked at the first element while `Pop` removed the last.
- The expiry heap was sorted by the wrong time field.
- The ready queue was a fixed-size ring buffer whose "full" error was ignored, so
  messages were silently lost once it filled. It is now a slice that grows as needed.
- Deleted messages were never removed from the message map. Additionally, deleted messages
  at the head of any of the heaps cause the reaper thread to stop performing state transitions
  (instead of the proper behaviour, which is discarding the message.)

**Result.** The same load that stalled the server after 18 s now runs to completion.
A 4.2-million-message run completed with no stall.

## Testing

```bash
go test -race ./internal/ -skip TestSoakMessage   # fast tests with the race detector
go test ./internal/ -run TestSoakMessage          # soak test (slow)
```

<!-- TODO: list what the tests cover. Add the heap ordering test if you haven't yet. -->

The tests cover push, delete, deleting with a wrong or expired handle, and deleting
the same message twice.

## Limitations and roadmap

- **Missing feature flags.** There are no logging feature flags. Adding them will boost performance for load testing.
- **No durability.** Messages live only in memory. A write-ahead log with recovery on
  startup is the next major step.
- **One mutex per queue** limits a single queue to roughly one core's throughput.
  Sharding a queue across several locks would remove that limit.
- **No authentication.** The delete-handle salt is a placeholder (`"not implemented"`).
- **Single node.** There is no replication or failover. DLQs must be on the same node as their source queue.
- **Idiomatic naming.** The queues are identified by IDs, which is not developer friendly.

### Future Features And Extensions

- **Durable Append-Only WAL** Allow the recovery of queues with a WAL. These should have checkpoints so they do not explode 
  in size.
- **Mutex Sharding** Moving to a multi-lock design so that multiple operations that do not effect each other may run at once.
  Will be more complex but should un-bound use from single-core performance.
- **Partitioning** Moving queue data to multiple QueueCores, possibly on multiple machines, would raise the low-end latency but 
  boost the saturation limit greatly, allowing us to perform horizontal scaling.
- **Showcase Cloud Site** A simple website that allows users to log in and make queues to test them. Will require a rework of
  the HTTPTransport, but hotloading new configurations is already a feature the project could use. 

## Project layout

```
cmd/simple_server/   server entry point, reads simple.yaml
cmd/simple_client/   example client
cmd/simple_sender/   example sender
internal/            queue core, heaps, reaper, HTTP transport, Go client
benchmarks/          saved benchmark results
```

<!-- TODO: update if you move the public API out of internal/. -->
