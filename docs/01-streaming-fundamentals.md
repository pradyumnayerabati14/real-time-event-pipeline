# Streaming Data Engineering — Fundamentals

This is your ground-up guide to the concepts behind the Real-Time Event Processing
Pipeline. Read it once before we write code. We'll refer back to it as we build.

---

## 1. What is a "data pipeline"?

A data pipeline is just a series of steps that moves data from where it's *produced*
to where it's *used*, doing some cleanup along the way. Think of a factory conveyor
belt: raw material goes in one end, gets shaped and inspected, and a finished part
comes out the other end.

Every pipeline has three logical stages:

- **Ingest** — get the data in (from an API, a file, a stream of events).
- **Process** — validate it, clean it, reshape it.
- **Store / Serve** — write it somewhere useful (a database, a warehouse, a file).

That's the whole job. Everything else is detail about *how* you do each stage
reliably and at scale.

---

## 2. Batch vs. Streaming — the core distinction

There are two fundamental ways to move data. This is the most important idea in the
whole field, so slow down here.

**Batch processing** collects data into a big pile and processes the whole pile on a
schedule. "Every night at 2am, take all of yesterday's sales and load them into the
warehouse." Data is *bounded* — it has a clear start and end (all of yesterday). This
is your **second project** (Cloud ETL).

**Stream processing** handles each piece of data *as it arrives*, continuously, one
at a time (or in tiny micro-batches). "A user just clicked a button — process that
click right now." Data is *unbounded* — it never stops; there's always more coming.
This is your **first project** (Real-Time Event Processing), and what this doc is about.

| | Batch | Streaming |
|---|---|---|
| Data arrives | In chunks, on a schedule | Continuously, one at a time |
| Latency | Minutes to hours | Milliseconds to seconds |
| Data shape | Bounded (has an end) | Unbounded (never ends) |
| Example | Nightly sales report | Live fraud detection |
| Our project | Cloud ETL | Real-Time Event Pipeline |

You use streaming when *waiting* is expensive: fraud detection, live dashboards,
alerting, recommendation updates. You use batch when freshness doesn't matter much
and simplicity/cost do.

---

## 3. What is an "event"?

An **event** is a record that *something happened* at a point in time. It's a fact,
already in the past, so it never changes once created. Examples:

- A user viewed a product (`product_viewed`)
- A payment succeeded (`payment_completed`)
- A sensor reported a temperature (`sensor_reading`)

An event is usually a small **JSON** object, like:

```json
{
  "event_id": "a1b2c3",
  "event_type": "product_viewed",
  "user_id": "u_8890",
  "product_id": "p_142",
  "event_timestamp": "2026-08-15T14:03:21Z"
}
```

A stream is just an endless sequence of these. Our pipeline's job is to catch each
one, make sure it's valid, tidy it up, and store it so analysts can query it.

---

## 4. The message broker — the heart of streaming

Here's the key problem. The thing *producing* events (a website, an app, a sensor)
and the thing *processing* them are two separate programs, often running at different
speeds. If the producer sends 10,000 events/second but your processor can only handle
5,000/second, what happens to the rest? They'd be lost.

The solution is a **message broker** (also called a message queue or event bus). It
sits *between* the producer and the consumer and acts as a buffer — a giant, durable,
ordered waiting line for messages.

```
  Producer  ──►  [ Message Broker ]  ──►  Consumer
 (generates)      (buffers/stores)        (processes)
```

The broker gives you three superpowers:

1. **Decoupling** — the producer doesn't need to know or care who consumes the data,
   or how fast. It just drops events in the broker and moves on.
2. **Buffering** — if the consumer is slow or briefly crashes, messages pile up safely
   in the broker instead of being lost. The consumer catches up later.
3. **Durability** — messages are stored (usually replicated across machines), so a
   crash doesn't lose data.

**Kafka** (on your resume) is the most famous message broker. On **GCP**, the managed
equivalent is **Pub/Sub** — same idea, but Google runs the servers for you. We're
using Pub/Sub.

### Pub/Sub vocabulary (memorize these four words)

- **Topic** — a named channel you publish messages to. Like a labeled mailbox
  ("product-events").
- **Publisher** — code that sends messages to a topic. (Our event generator.)
- **Subscription** — a named "cursor" attached to a topic that tracks which messages
  a consumer has and hasn't seen yet.
- **Subscriber** — code that pulls messages from a subscription and processes them.
  (Our processor.)

One important detail: you publish to a *topic*, but you consume from a *subscription*.
Multiple subscriptions can hang off one topic, and each gets its own independent copy
of every message. This is how the same event stream can feed several different
consumers (a processor, a real-time dashboard, an archiver) without them interfering.

### Acknowledgement (ack) — how the broker knows you're done

When your subscriber pulls a message, the broker doesn't delete it immediately. It
waits for you to **ack** (acknowledge) it — your signal of "I've successfully processed
this, you can drop it." If your code crashes *before* acking, the broker assumes the
message wasn't handled and **redelivers** it later. This is what makes streaming
reliable: nothing is considered done until you say so.

---

## 5. Schemas & validation — trust nothing

Real event streams are messy. A buggy app might send an event with a missing field, a
number where a string should be, or complete garbage. If you blindly load that into
your warehouse, you poison your analytics.

A **schema** is a contract that says exactly what a valid event looks like: which
fields must exist, their types, and any rules (e.g. `amount` must be ≥ 0). **Validation**
is the step where you check each event against the schema *before* trusting it.

Two outcomes for every event:
- **Valid** → transform it and send it onward to storage.
- **Invalid** → do NOT drop it silently. Route it to a **dead-letter** location (a
  separate topic or table for "bad" messages) so you can investigate later.

A pipeline that silently discards bad data is worse than useless — it hides problems.
"Fail loud, quarantine the bad, keep the good flowing" is the streaming mindset.

---

## 6. Idempotency & "exactly / at-least once"

Because brokers redeliver on failure, your consumer *will* sometimes see the same
event twice. If processing an event twice causes a bug (e.g. you count a purchase
twice), you have a problem.

**Idempotent** processing means: handling the same event twice produces the same
result as handling it once. The classic trick is to give every event a unique
`event_id` and design your storage so that re-inserting the same `event_id` is
harmless (it overwrites or is ignored rather than duplicating).

- **At-least-once delivery** (Pub/Sub's default): every message is delivered, but
  maybe more than once. *You* make processing idempotent to handle the duplicates.
- **Exactly-once**: harder and more expensive; often you approximate it with
  at-least-once + idempotency, which is what most real pipelines do.

---

## 7. The sink — where processed data lands

The **sink** is the final destination. For analytics, you want a **data warehouse**:
a database optimized for *querying huge amounts of data fast*, rather than for
frequent small writes.

On GCP that's **BigQuery**. Analysts write SQL against it. Our pipeline's whole
purpose is to keep BigQuery filled with clean, validated events so people can answer
questions like "how many product views per hour, by region?"

---

## 8. Our architecture (what we're building)

```
 ┌──────────────┐   publish   ┌──────────────┐   pull    ┌──────────────┐   insert   ┌────────────┐
 │    Event     │ ──────────► │   Pub/Sub    │ ────────► │   Processor  │ ─────────► │  BigQuery  │
 │  Generator   │             │    Topic     │           │  (validate + │            │  (warehouse│
 │ (publisher)  │             │              │           │   transform) │            │   / sink)  │
 └──────────────┘             └──────┬───────┘           └──────┬───────┘            └────────────┘
                                     │                          │ bad events
                                     │                          ▼
                                     │                   ┌──────────────┐
                                     └── dead-letter ───►│ Dead-letter  │
                                                         │   topic      │
                                                         └──────────────┘
```

Step by step, this is exactly the flow we'll build:

1. **Event Generator** — a Python script that fabricates realistic JSON events
   (product views, purchases, etc.) and publishes them to a Pub/Sub topic. This
   simulates a real app producing a live stream.
2. **Pub/Sub Topic + Subscription** — the buffer. Events wait here safely.
3. **Processor** — a Python subscriber that pulls each event, validates it against a
   schema, transforms it into a clean row, and inserts it into BigQuery. Bad events go
   to a dead-letter topic.
4. **BigQuery** — the warehouse where clean events accumulate, ready for SQL analytics.

Each numbered task in the build maps to one of these boxes. Next up: getting your GCP
account ready so these managed services actually exist to talk to.

---

## Glossary (quick reference)

- **Event**: an immutable record that something happened.
- **Stream**: an unbounded, continuous sequence of events.
- **Message broker / Pub/Sub**: durable buffer between producer and consumer.
- **Topic**: named channel you publish to.
- **Subscription**: cursor a consumer reads from.
- **Ack**: signal that a message was successfully processed.
- **Schema**: contract defining a valid event.
- **Dead-letter**: quarantine for invalid/failed messages.
- **Idempotent**: processing the same event twice == processing it once.
- **Sink**: final destination for processed data.
- **Warehouse / BigQuery**: database optimized for analytics queries.
