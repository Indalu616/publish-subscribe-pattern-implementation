# SmartFlow (CSC408 Spring 2026) — (Clients + Simulation + Benchmarking)
This project (`Assig1_1`) contains **(Clients (subscriber and publisher) + Simulation + Benchmarking) implementation** for SmartFlow Part 1 using **QUIC in Java** via the **Kwik** library:

- **Publishers** generate random smart-city events and publish them to the broker.
- **Subscribers** subscribe to a topic and receive pushed events from the broker.
- **SimulationRunner** orchestrates many publishers/subscribers under configurable load.
- **BenchmarkRunner** computes latency stats and exports CSV for report graphs.

It also defines the **shared protocol contract** (wire formats + topics) that **Person 1 (Broker)** and **Person 3 (Routing/Security)** must match for integration.

---

## What’s in this repo (What I have implemented so far)

- **Protocol + event model**
    ***For details about how the code logic works and the why question, I have put it a comment so you can refer that***
  - `src/main/java/org/example/common/Protocol.java` (**shared contract**)
  - `src/main/java/org/example/common/Event.java`
- **Clients**
  - `src/main/java/org/example/publisher/Publisher.java` (QUIC publisher)
  - `src/main/java/org/example/subscriber/Subscriber.java` (Part 1 QUIC subscriber)
  - `src/main/java/org/example/subscriber/SmartSubscriber.java` (placeholder for Part 2 flow)
- **Simulation + benchmarking**
  - `src/main/java/org/example/simulation/SimulationRunner.java`
  - `src/main/java/org/example/simulation/BenchmarkRunner.java`
- **Demo entry point**
  - `src/main/java/org/example/Main.java` (runs light/medium/heavy scenarios and writes CSV)

---

## Requirements

- **Java**: 11+
- **Build tool**: Maven
- **Dependencies** (already in `pom.xml`)
  - you can find the dependency added as shown below in the pom.xml file, please do not change the version number as it may cause some potential issues
  - `    <dependency>
            <groupId>tech.kwik</groupId>
            <artifactId>kwik</artifactId>
            <version>0.10.8</version>
        </dependency>
        `
  - `tech.kwik:kwik` (QUIC)
  - `org.bouncycastle:bcpkix-jdk18on` (crypto support used by other components / certificate tooling)

Notes:
- This client code uses `noServerCertificateCheck()` for simplicity while integrating. For the final demo, Person 3 can replace this with a proper trust setup.

---

## Quick start (run the simulation + benchmarks)
***In order get the application up and running, create a Broker with IP: Address as localhost and port number 4000, and set ALPN to 'smartflow'***

### 1) Start Person 1’s broker ( Guide for Broker implementation)

Person 2’s code assumes a broker is listening at:

- **host**: `localhost`
- **port**: `4000`
- **ALPN / application protocol**: `smartflow`

Person 1’s QUIC server must accept that ALPN and implement the wire protocol described below.

### 2) Build

From the project root:

```bash
mvn -q -DskipTests package
```

This produces a runnable shaded jar in `target/` (the `pom.xml` is configured to use `org.example.Main`).

### 3) Run

```bash
java -jar target/quic-demo-1.0-SNAPSHOT.jar
```

You should see 3 scenarios run back-to-back:
- Light load → writes `results_light.csv`
- Medium load → writes `results_medium.csv`
- Heavy load → writes `results_heavy.csv`

Each CSV contains:
- `=== Summary ===` section with per-topic stats (min/mean/p95/p99/max, throughput)
- `=== Raw Events ===` section for scatter plots (sequence, timestamps, latency)

---

## Configuration (what to edit for your experiments)

The easiest place to tune experiments is `SimulationRunner.Config`:

- **brokerHost / brokerPort**
- **publisherCount / subscriberCount**
- **eventsPerSecond** (per publisher)
- **simulatedDelayMs** (per event, inside publisher loop)
- **durationSeconds**
- **topics** (which topics subscribers will subscribe to)

`Main.java` uses the convenience presets:
- `SimulationRunner.lightLoad(host, port)`
- `SimulationRunner.mediumLoad(host, port)`
- `SimulationRunner.heavyLoad(host, port)`

---

## Team standard: wire protocol (MUST match exactly)

**Delimiter**: the pipe character `|`

**Framing**: each message is a UTF-8 line terminated by `\n`.

### Commands

#### PUBLISH (Publisher → Broker)

Format:

```
PUBLISH|topic|payload|senderTimestampMs|sequenceId
```

Example:

```
PUBLISH|TRAFFIC.accident|Accident on Sheikh Zayed Road|1712000000000|42
```

Semantics:
- `senderTimestampMs`: epoch millis at send time (used for latency measurement)
- `sequenceId`: global increasing id in current client implementation (see note below)

#### SUBSCRIBE (Subscriber → Broker) — Part 1

Format:

```
SUBSCRIBE|topic
```

Example:

```
SUBSCRIBE|WEATHER.storm
```

#### EVENT (Broker → Subscriber)

Format:

```
EVENT|topic|payload|senderTimestampMs|sequenceId
```

Example:

```
EVENT|TRAFFIC.accident|Accident on Sheikh Zayed Road|1712000000000|42
```

This is what `Event.fromWire(...)` expects.

#### BROKER (Routing Service → SmartSubscriber) — Part 2

Format:

```
BROKER|host|port
```

Example:

```
BROKER|localhost|5001
```

This is the integration contract for Person 3’s routing service. (Person 2’s `SmartSubscriber` is currently a placeholder in this Part 1 repo.)

---

## Team standard: allowed characters / escaping rules

Because the protocol uses a delimiter (`|`) and line-based framing (`\n`), all components must follow **one** rule set.

**Current implementation assumption (recommended team rule):**
- `topic` MUST NOT contain `|` or `\n`
- `payload` MUST NOT contain `|` or `\n`

If you need arbitrary payloads later, the team should upgrade the protocol to one of:
- Base64-encode `payload`
- JSON with length-prefix framing
- QUIC datagrams / length-delimited frames

But for this assignment’s scope, the restriction above is simplest and matches the current code.

---

## Team standard: topic naming + routing expectations

Topics are defined in `Protocol.ALL_TOPICS` and follow:

```
PREFIX.suffix
```

Examples:
- `TRAFFIC.accident`
- `WEATHER.sandstorm`
- `ELECTRICITY.outage`

Person 3 can route by **prefix** using:
- `Protocol.topicPrefix(topic)` which returns `TRAFFIC`, `WEATHER`, `WATER`, etc.

For Part 2 thematic brokers, recommended mapping:
- **Traffic Broker**: `TRAFFIC.*`
- **Weather Broker**: `WEATHER.*`
- **Utilities Broker**: `WATER.*`, `ELECTRICITY.*` (and any future utility-related prefixes)

---

## QUIC / Kwik expectations (integration contract)

Both `Publisher` and `Subscriber` connect with:

- URI: `quic://<host>:<port>`
- ALPN: `smartflow`
- TLS verification: disabled in clients via `noServerCertificateCheck()` during integration

### Stream usage (important for Person 1)

- **Publisher**: opens a **new unidirectional stream per event**, writes one `PUBLISH...` line, closes stream.
- **Subscriber**: opens **one bidirectional stream**, writes the `SUBSCRIBE...` line, then reads pushed `EVENT...` lines from the stream input.

So, the broker must:
- Read incoming unidirectional streams for `PUBLISH`
- Keep subscriber streams open and continuously write `EVENT` lines to them for pushes

---

## Benchmarking output (what Person 2 provides to the report)

After each simulation scenario, `BenchmarkRunner.analyze(...)` prints:
- total events received
- simulation duration
- overall throughput (events/sec)
- per-topic latency stats: min / mean / p95 / p99 / max

And exports a CSV with:
- per-topic summary rows (good for bar charts)
- raw per-event rows (good for scatter/box plots)

---

## Known gaps / TODOs for Part 2 (so the team isn’t surprised)

- `SmartSubscriber.java` is currently **empty** in this `Assig1_1` Part 1 repo.
  - In Part 2 (`Assig1_2`), it should implement:
    1) connect to routing service
    2) send `SUBSCRIBE|topic`
    3) receive `BROKER|host|port`
    4) connect directly to that broker and keep receiving `EVENT|...`

---

## Troubleshooting

- **Subscriber receives nothing**
  - Ensure Person 1 broker is actually listening on `localhost:4000`
  - Ensure broker uses ALPN `smartflow`
  - Ensure broker writes `EVENT|...` messages terminated by `\n` on the subscriber’s stream
- **Parse errors**
  - Ensure no extra `|` appear in `payload`
  - Ensure all `EVENT` messages have 5 fields
- **QUIC handshake failures**
  - Confirm you’re using Kwik-compatible server settings
  - If Person 3 enables strict TLS, remove `noServerCertificateCheck()` and install trust properly

---

## Ownership / credits (required for assignment headers)

Course: **CSC408 Distributed Information Systems (Spring 2026)**  
Section: **104**  
Group: **6**  
Members: **Indalu-1093915, Yohannis-1093892, Biniam-1093887**

