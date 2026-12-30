# Real-Time Fraud Detection

Fraud detection requires analyzing complex relationships (graph) and patterns in real-time, often while ingesting high volumes of transaction data. Uni's **concurrent transactions** with **L0 memory buffering** suits high-velocity ingest combined with queries that see each transaction as soon as it commits.

## Why Uni for Fraud Detection?

| Challenge | Traditional Approach | Uni Approach |
|-----------|----------------------|--------------|
| **Ingest Rate** | Graph DBs struggle with high write loads; Relational DBs can't do hops. | **L0 Buffer**: Writes hit memory first (WAL-backed), amortized flush to disk. |
| **Freshness** | "Eventual consistency" or ETL lag (minutes/hours). | **Reads include memory**: a committed write is visible to the next query, before it is flushed; a transaction also sees its own writes. |
| **Deep Links** | Detecting "Payment Rings" requires 3+ hops. SQL joins choke. | **CSR Cache**: each hop is a lookup in memory, not a join. |

---

## Scenario: Payment Ring Detection

We want to detect a circular payment pattern: `User A -> User B -> User C -> User A` happening within a short time window.

### 1. Schema Definition

We model `Users`, `Devices`, and `IPs` as nodes to detect shared infrastructure usage. `Transactions` are edges with timestamps.

**Conceptual schema (illustrative):**
```json
{
  "labels": {
    "User": { "id": 1 },
    "Device": { "id": 2 },
    "IP": { "id": 3 }
  },
  "edge_types": {
    "SENT_MONEY": { "id": 1, "src_labels": ["User"], "dst_labels": ["User"] },
    "USED_DEVICE": { "id": 2, "src_labels": ["User"], "dst_labels": ["Device"] },
    "USED_IP": { "id": 3, "src_labels": ["User"], "dst_labels": ["IP"] }
  },
  "properties": {
    "SENT_MONEY": {
      "amount": { "type": "Float64", "nullable": false },
      "ts": { "type": "Int64", "nullable": false }
    },
    "User": {
      "id": { "type": "String", "nullable": false },
      "risk_score": { "type": "Float32", "nullable": true }
    }
  },
  "indexes": [
    { "type": "Scalar", "label": "User", "properties": ["id"], "index_type": "BTree" }
  ]
}
```

**Schema (Rust example):**
```rust
use uni_db::{DataType, IndexType, ScalarType};

db.schema()
    .label("User")
        .property("id", DataType::String)
        .property_nullable("risk_score", DataType::Float32)
        .index("id", IndexType::Scalar(ScalarType::BTree)) // finds the sender
        .done()
    .label("Device")
        .done()
    .label("IP")
        .done()
    .edge_type("SENT_MONEY", &["User"], &["User"])
        .property("amount", DataType::Float64)
        .property("ts", DataType::Int64)
        .done()
    .edge_type("USED_DEVICE", &["User"], &["Device"])
        .done()
    .edge_type("USED_IP", &["User"], &["IP"])
        .done()
    .apply()
    .await?;
```

### 2. Configuration

For high write throughput, we let the **L0 Buffer** grow, so that each flush writes one large batch instead of many small ones. This does not put committed transactions at risk: the **WAL** has them before `commit` returns.

**Rust config example:**
```rust
use std::time::Duration;
use uni_db::UniConfig;

let mut config = UniConfig::default();
config.auto_flush_threshold = 100_000; // Flush at 100K mutations (default 10K) ...
config.auto_flush_interval = Some(Duration::from_secs(60)); // ... or once a minute (default 5 s)

let db = Uni::open("./fraud_graph")
    .config(config)
    .build()
    .await?;
```

Whichever limit is reached first flushes. An interval of milliseconds would make the threshold meaningless and write a small table fragment each time. A larger buffer costs memory and makes the log longer to replay after a crash.

### 3. Streaming Ingestion

Use the **embedded Rust API** to ingest transactions as they happen.

```rust
// Rust API Example (parameterized Cypher)
// Mutations run inside a transaction; the read-only `query_with`
// path rejects CREATE with `UniError::ReadOnly`.
let session = db.session();
let tx = session.tx().await?;
tx.query_with(
    "MATCH (a:User {id: $src}), (b:User {id: $dst})
     CREATE (a)-[:SENT_MONEY {amount: $amount, ts: $ts}]->(b)"
)
    .param("src", user_a_id)
    .param("dst", user_b_id)
    .param("amount", 5000.00)
    .param("ts", current_time)
    .fetch_all()
    .await?;
// Run the checks of sections 4 and 5 on `tx` here: it sees the new edge.
// Then commit, or call `tx.rollback()` to refuse the payment.
tx.commit().await?;
```

### 4. Real-time Detection Query

Run this query in the transaction that records the payment, before it commits. It finds the rings of exactly three payments that go through the sender: each ring appears once, starting at the sender.

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
(
    db.schema()
    .label("User").property("id", "string").property_nullable("risk_score", "float32")
    .index("id", "btree").done()
    .label("Device").done()
    .label("IP").done()
    .edge_type("SENT_MONEY", ["User"], ["User"])
    .property("amount", "float").property("ts", "int").done()
    .edge_type("USED_DEVICE", ["User"], ["Device"]).done()
    .edge_type("USED_IP", ["User"], ["IP"]).done()
    .apply()
)
sender, threshold = "u1", 0
-->
```cypher
// Rings through the sender of this payment
MATCH (a:User {id: $sender})-[t1:SENT_MONEY]->(b:User)-[t2:SENT_MONEY]->(c:User)-[t3:SENT_MONEY]->(a)

// Filter recent transactions only (e.g., last 1 hour)
WHERE t1.ts > $threshold AND t2.ts > $threshold AND t3.ts > $threshold

// Return the cycle details
RETURN a.id, b.id, c.id, t1.amount, t2.amount, t3.amount
```

For rings of four, run a second query with one more `-[t4:SENT_MONEY]->(d:User)` in the pattern.

### 5. Identity Resolution Query

Check if the sender shares an IP or Device with known fraudsters.

```cypher
MATCH (sender:User {id: $sender})-[:USED_DEVICE|USED_IP]->(shared)<-[:USED_DEVICE|USED_IP]-(other:User)
WHERE other.risk_score > 0.8 AND other <> sender
RETURN count(DISTINCT other) AS suspicious_links
```

### Key Advantages

*   **Ingest Speed**: Uni's L0 buffer acts like a Write-Optimized Store (WOS), handling spikes in transaction volume without blocking readers.
*   **Latency**: The check starts at one indexed user and follows only their payments, through the in-memory CSR cache.
*   **Data Locality**: The graph structure and properties are co-located; no need to query a separate cache for "risk scores".
