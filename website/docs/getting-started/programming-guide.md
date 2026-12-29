# Programming Guide

This guide walks you through building applications with Uni using the Rust or Python API. Select your preferred language - all code examples will switch to match your choice.

The examples build on each other: read them from top to bottom, and keep one session or program open. Blocks that need something you may not have, such as a bucket, say so.

## Prerequisites

Before starting, ensure you have Uni installed for your language:

=== "Rust"

    Add Uni to your `Cargo.toml`:

    ```toml
    [dependencies]
    uni-db = "7"
    tokio = { version = "1", features = ["full"] }
    ```

=== "Python"

    Install from PyPI (Python 3.12 or newer) or build from source:

    ```bash
    pip install uni-db

    # Or build from source, in a clone of the repository
    cd bindings/uni-db
    pip install maturin
    maturin develop --release
    ```

---

## Opening a Database

The first step is opening or creating a database. Uni uses a builder pattern for configuration.

=== "Rust"

    ```rust
    use uni_db::*;

    #[tokio::main]
    async fn main() -> Result<()> {
        // Open or create a database (creates if doesn't exist)
        let db = Uni::open("./my-graph").build().await?;
        db.shutdown().await?; // release the store before opening it again

        // Open existing database (fails if doesn't exist)
        let db = Uni::open_existing("./my-graph").build().await?;
        db.shutdown().await?;

        // Create new database (fails if already exists)
        let db = Uni::create("./new-graph").build().await?;

        // In-memory database (for testing)
        let db = Uni::in_memory().build().await?;

        Ok(())
    }
    ```

=== "Python"

    ```python
    import uni_db

    # Open or create a database (creates if doesn't exist)
    db = uni_db.Uni.open("./my-graph")
    db.shutdown()  # release the store before opening it again

    # Open existing database (fails if doesn't exist)
    db = uni_db.Uni.open_existing("./my-graph")
    db.shutdown()

    # Create new database (fails if already exists)
    db = uni_db.Uni.create("./new-graph")

    # Temporary in-memory database
    tmp = uni_db.Uni.temporary()

    # Use the builder for advanced configuration
    with uni_db.UniBuilder.open("./my-graph").cache_size(1024 * 1024 * 1024).build() as db:
        ...  # leaving the block shuts the database down
    ```

### Configuration Options

Configure cache size, parallelism, and other options. One process holds a store for writing at a time, so each example here closes the database before the next one opens it:

=== "Rust"

    ```rust
    use uni_db::UniConfig;

    let db = Uni::open("./my-graph")
        .config(UniConfig {
            cache_size: 2 * 1024 * 1024 * 1024,  // 2 GB cache
            parallelism: 8,                       // partitions per query plan
            ..Default::default()
        })
        .build()
        .await?;
    db.shutdown().await?;
    ```

=== "Python"

    ```python
    db = (
        uni_db.UniBuilder.open("./my-graph")
        .cache_size(2 * 1024 * 1024 * 1024)  # 2 GB cache
        .parallelism(8)                       # partitions per query plan
        .build()
    )
    db.shutdown()
    ```

### Cloud Storage

Open databases directly from cloud object stores:

=== "Rust"

    ```rust
    // Amazon S3
    let db = Uni::open("s3://my-bucket/graph-data").build().await?;

    // Google Cloud Storage
    let db = Uni::open("gs://my-bucket/graph-data").build().await?;

    // Azure Blob Storage (account from AZURE_STORAGE_ACCOUNT_NAME or the config)
    let db = Uni::open("az://my-container/graph-data").build().await?;

    // An S3-compatible service with explicit settings
    let db = Uni::open("s3://my-bucket/graph-data")
        .storage_option("aws_endpoint", "http://localhost:9000")
        .storage_option("aws_access_key_id", "minio")
        .storage_option("aws_secret_access_key", "minio-secret")
        .build()
        .await?;
    ```

=== "Python"

    <!-- doc-run: skip reason="needs cloud buckets and credentials" -->
    ```python
    # Amazon S3
    db = uni_db.UniBuilder.open("s3://my-bucket/graph-data").build()

    # Google Cloud Storage
    db = uni_db.UniBuilder.open("gs://my-bucket/graph-data").build()

    # Azure Blob Storage
    db = uni_db.UniBuilder.open("az://my-container/graph-data").build()

    # An S3-compatible service with explicit settings
    db = (
        uni_db.UniBuilder.open("s3://my-bucket/graph-data")
        .storage_options({
            "aws_endpoint": "http://localhost:9000",
            "aws_access_key_id": "minio",
            "aws_secret_access_key": "minio-secret",
        })
        .build()
    )
    ```

Credentials and endpoints come from the environment (`AWS_*` including web identity, container credentials and a named profile through `AWS_PROFILE`, `GOOGLE_*` / `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_*`). A typed configuration (`cloud_storage` in Rust, `cloud_config` in Python) overrides the environment, and raw storage options override both. Each store keeps everything it writes under its own prefix, so several stores can share a bucket. See [Storage & Cloud Durability](../features/storage-cloud.md) for the layout and the full precedence rules.

### Hybrid Mode (Local + Cloud)

Hybrid mode keeps commits in a local WAL, so they don't wait on the object store, and keeps the data in the object store:

=== "Rust"

    ```rust
    use uni_db::CloudStorageConfig;

    // WAL and ID allocator local, data in S3, configured from the environment
    let db = Uni::open("./local-wal")
        .hybrid("s3://my-bucket/graph-data")
        .build()
        .await?;

    // ... or with an explicit configuration
    let db = Uni::open("./local-wal")
        .hybrid("s3://my-bucket/graph-data")
        .cloud_storage(CloudStorageConfig::S3 {
            bucket: "my-bucket".to_string(),
            region: Some("us-east-1".to_string()),
            endpoint: None,
            access_key_id: None, // None: from the environment
            secret_access_key: None,
            session_token: None,
            virtual_hosted_style: false,
        })
        .build()
        .await?;
    ```

=== "Python"

    <!-- doc-run: skip reason="needs a cloud bucket and credentials" -->
    ```python
    db = (
        uni_db.UniBuilder.open("./local-wal")
        .hybrid("./local-wal", "s3://my-bucket/graph-data")
        .build()
    )
    ```

In hybrid mode:

- **Writes** go to the local WAL + L0 buffer, so commits don't wait on the object store
- **Flushes** persist data to cloud storage (configurable interval, default 5 seconds)
- **Reads** merge local L0 with cloud storage data
- **`shutdown()`** flushes, so after a clean close every commit is in the object store (a flush that fails there is logged, and the commits stay in the local WAL)
- **One host at a time** holds the store; a second host's writable open fails with `StoreLocked`
- A lost local directory loses only commits not yet flushed; the store reopens from the object store with a fresh directory.
- A host that crashed with unflushed commits and comes back after another host has opened the store fails with `StaleWal` instead of replaying a WAL the store has moved on from. `set_aside_stale_wal()` moves that WAL aside and opens.

### Auto-Flush Configuration

Control when data is flushed to storage:

=== "Rust"

    ```rust
    use std::time::Duration;
    use uni_db::UniConfig;

    let mut config = UniConfig::default();
    config.auto_flush_threshold = 10_000; // Flush at 10K mutations
    config.auto_flush_interval = Some(Duration::from_secs(5)); // Or every 5 seconds
    config.auto_flush_min_mutations = 1; // With at least 1 mutation

    let db = Uni::open("./my-graph").config(config).build().await?;
    db.shutdown().await?; // release the store before opening it again

    // Disable time-based flush (mutation threshold only)
    let mut config = UniConfig::default();
    config.auto_flush_interval = None;
    let db = Uni::open("./my-graph").config(config).build().await?;
    ```

=== "Python"

    ```python
    import uni_db

    db = (
        uni_db.UniBuilder.open("./my-graph")
        .config({
            "auto_flush_threshold": 10_000,   # Flush at 10K mutations
            "auto_flush_interval": 5.0,       # Or every 5 seconds (float seconds or a timedelta)
            "auto_flush_min_mutations": 1,    # With at least 1 mutation
        })
        .build()
    )
    db.shutdown()  # release the store before opening it again

    # Disable time-based flush (mutation threshold only)
    db = uni_db.UniBuilder.open("./my-graph").config({"auto_flush_interval": None}).build()
    ```

---

## Defining Schema

Before inserting data, define your graph schema with vertex labels, edge types, and properties.

!!! warning "`.property()` and `.vector()` declare a required value"
    A property declared with `.property(...)` or `.vector(...)` is `NOT NULL`: every write to the label or edge type must give it a value, also a write that updates a row stored before the declaration. A write without it fails with `UniError::Constraint` (Python `UniConstraintError`).

    Declare an optional property with `.property_nullable(...)`, and an optional vector with `.property_nullable("embedding", DataType::Vector { dimensions: 384 })` in Rust or `.property_nullable("embedding", "vector:384")` in Python. In Cypher DDL a property is optional unless it says `NOT NULL`.

### Using the Schema Builder

=== "Rust"

    ```rust
    db.schema()
        // Define Person vertex type
        .label("Person")
            .property("name", DataType::String)
            .property("age", DataType::Int32)
            .property_nullable("email", DataType::String)
            .index("name", IndexType::Scalar(ScalarType::BTree))
        // Define Company vertex type
        .label("Company")
            .property("name", DataType::String)
            .property("founded", DataType::Int32)
        // Define WORKS_AT edge type (Person -> Company)
        .edge_type("WORKS_AT", &["Person"], &["Company"])
            .property("since", DataType::Int32)
            .property_nullable("role", DataType::String)
        // Define KNOWS edge type (Person -> Person)
        .edge_type("KNOWS", &["Person"], &["Person"])
        .apply()
        .await?;
    ```

=== "Python"

    ```python
    schema = db.schema()

    # Define Person vertex type
    schema = (
        schema.label("Person")
        .property("name", "string")
        .property("age", "int")
        .property_nullable("email", "string")
        .index("name", "btree")
        .done()
    )

    # Define Company vertex type
    schema = (
        schema.label("Company")
        .property("name", "string")
        .property("founded", "int")
        .done()
    )

    # Define edge types
    schema = (
        schema.edge_type("WORKS_AT", ["Person"], ["Company"])
        .property("since", "int")
        .property_nullable("role", "string")
        .done()
    )

    schema = (
        schema.edge_type("KNOWS", ["Person"], ["Person"])
        .done()
    )

    # Apply all schema changes
    schema.apply()
    ```

### Quick Schema Methods

For simple cases, use the schema builder (Rust) or direct schema calls (Python):

=== "Rust"

    ```rust
    db.schema()
        .label("Person")
            .property("name", DataType::String)
            .property_nullable("email", DataType::String)
            .index("name", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await?;
    ```

=== "Python"

    ```python
    # Use the schema builder for quick definitions too
    (
        db.schema()
        .label("Person")
        .property("name", "string")
        .property_nullable("email", "string")
        .index("name", "btree")
        .apply()
    )
    ```

### Schemaless Labels

!!! tip "Flexible Schema Development"
    Labels without property definitions support flexible, schemaless properties. Properties not in the schema are automatically stored in `overflow_json` and are queryable via automatic query rewriting.

=== "Rust"

    ```rust
    // Create a label with NO properties defined
    db.schema().label("Document").apply().await?;

    let session = db.session();

    // Insert with arbitrary properties
    let tx = session.tx().await?;
    tx.execute("CREATE (:Document {
        title: 'Research Paper',
        author: 'Alice',
        tags: ['ml', 'nlp'],
        year: 2024
    })").await?;
    tx.commit().await?;

    // Query works normally (automatic rewriting)
    let results = session.query("
        MATCH (d:Document)
        WHERE d.author = 'Alice' AND d.year > 2023
        RETURN d.title, d.tags
    ").await?;

    // Later, promote frequently-queried properties to schema
    db.schema()
        .label("Document")
        .property("title", DataType::String)  // Now typed column
        .property("author", DataType::String) // Now typed column
        .apply().await?;
    // 'tags' and 'year' remain in overflow_json.
    // From here on, every new Document needs a title and an author.
    ```

=== "Python"

    ```python
    # Create a label with NO properties defined
    db.schema().label("Document").apply()

    session = db.session()

    # Insert with arbitrary properties
    tx = session.tx()
    tx.execute("""CREATE (:Document {
        title: 'Research Paper',
        author: 'Alice',
        tags: ['ml', 'nlp'],
        year: 2024
    })""")
    tx.commit()

    # Query works normally (automatic rewriting)
    results = session.query("""
        MATCH (d:Document)
        WHERE d.author = 'Alice' AND d.year > 2023
        RETURN d.title, d.tags
    """)

    # Later, promote frequently-queried properties to schema
    (
        db.schema()
        .label("Document")
        .property("title", "string")  # Now typed column
        .property("author", "string") # Now typed column
        .apply()
    )
    # 'tags' and 'year' remain in overflow_json.
    # From here on, every new Document needs a title and an author.
    ```

**Use Cases:**
- 🚀 Rapid prototyping without predefined schema
- 📝 User-defined metadata fields
- 🔄 Evolving schemas without migrations
- 🎯 Optional/rare properties

**Performance:**
- Schema properties: Fast filtering/sorting (columnar)
- Overflow properties: Slower but flexible (stored together in one binary `overflow_json` column, decoded per row)

[Learn more about schemaless properties →](../guides/schema-design.md#schemaless-properties-overflow)

---

## Basic Queries

Execute Cypher queries to read and write data.

### Creating Data

=== "Rust"

    ```rust
    let session = db.session();
    let tx = session.tx().await?;

    // Create single vertices
    tx.execute("CREATE (p:Person {name: 'Grace', age: 41})").await?;
    tx.execute("CREATE (c:Company {name: 'TechCorp', founded: 2010})").await?;

    // Create multiple vertices and an edge
    tx.execute(r#"
        CREATE (alice:Person {name: 'Alice', age: 30})
        CREATE (bob:Person {name: 'Bob', age: 25})
        CREATE (alice)-[:KNOWS {since: 2020}]->(bob)
    "#).await?;

    // Create edge between existing vertices
    tx.execute(r#"
        MATCH (a:Person {name: 'Alice'}), (c:Company {name: 'TechCorp'})
        CREATE (a)-[:WORKS_AT {since: 2022, role: 'Engineer'}]->(c)
    "#).await?;

    tx.commit().await?;
    ```

=== "Python"

    ```python
    session = db.session()
    tx = session.tx()

    # Create single vertices
    tx.execute("CREATE (p:Person {name: 'Grace', age: 41})")
    tx.execute("CREATE (c:Company {name: 'TechCorp', founded: 2010})")

    # Create multiple vertices and an edge
    tx.execute("""
        CREATE (alice:Person {name: 'Alice', age: 30})
        CREATE (bob:Person {name: 'Bob', age: 25})
        CREATE (alice)-[:KNOWS {since: 2020}]->(bob)
    """)

    # Create edge between existing vertices
    tx.execute("""
        MATCH (a:Person {name: 'Alice'}), (c:Company {name: 'TechCorp'})
        CREATE (a)-[:WORKS_AT {since: 2022, role: 'Engineer'}]->(c)
    """)

    tx.commit()
    ```

### Reading Data

=== "Rust"

    ```rust
    let session = db.session();

    // Simple query
    let results = session.query("MATCH (p:Person) RETURN p.name, p.age").await?;

    for row in results.rows() {
        let name: String = row.get("p.name")?;
        let age: i32 = row.get("p.age")?;
        println!("{} is {} years old", name, age);
    }

    // Query with filtering and ordering
    let results = session.query(r#"
        MATCH (p:Person)
        WHERE p.age >= 25
        RETURN p.name AS name, p.age AS age
        ORDER BY p.age DESC
        LIMIT 10
    "#).await?;

    for row in results.rows() {
        println!("{}: {}", row.get::<String>("name")?, row.get::<i32>("age")?);
    }
    ```

=== "Python"

    ```python
    session = db.session()

    # Simple query
    results = session.query("MATCH (p:Person) RETURN p.name AS name, p.age AS age")

    for row in results:
        print(f"{row['name']} is {row['age']} years old")

    # Query with filtering and ordering
    results = session.query("""
        MATCH (p:Person)
        WHERE p.age >= 25
        RETURN p.name AS name, p.age AS age
        ORDER BY p.age DESC
        LIMIT 10
    """)

    for row in results:
        print(f"{row['name']}: {row['age']}")
    ```

### Parameterized Queries

Always use parameters for user-provided values to prevent injection attacks:

=== "Rust"

    ```rust
    let session = db.session();

    // Single parameter
    let results = session.query_with("MATCH (p:Person) WHERE p.name = $name RETURN p")
        .param("name", "Alice")
        .fetch_all()
        .await?;

    // Multiple parameters
    let results = session.query_with(r#"
        MATCH (p:Person)
        WHERE p.age >= $min_age AND p.age <= $max_age
        RETURN p.name AS name, p.age AS age
    "#)
        .param("min_age", 20)
        .param("max_age", 40)
        .fetch_all()
        .await?;

    // Parameters from HashMap
    let params = HashMap::from([
        ("name", Value::from("Alice")),
        ("company", Value::from("TechCorp")),
    ]);
    let results = session.query_with(
        "MATCH (p:Person {name: $name})-[:WORKS_AT]->(c:Company {name: $company}) RETURN p, c"
    )
        .params(params)
        .fetch_all()
        .await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Single parameter
    results = (
        session.query_with("MATCH (p:Person) WHERE p.name = $name RETURN p.name AS name")
        .param("name", "Alice")
        .fetch_all()
    )

    # Multiple parameters
    results = (
        session.query_with("""
            MATCH (p:Person)
            WHERE p.age >= $min_age AND p.age <= $max_age
            RETURN p.name AS name, p.age AS age
        """)
        .param("min_age", 20)
        .param("max_age", 40)
        .fetch_all()
    )

    # Parameters from dict
    params = {"name": "Alice", "company": "TechCorp"}
    results = (
        session.query_with("""
            MATCH (p:Person {name: $name})-[:WORKS_AT]->(c:Company {name: $company})
            RETURN p.name AS person, c.name AS company
        """)
        .params(params)
        .fetch_all()
    )
    ```

---

## Graph Traversals

Traverse relationships to explore connected data.

### Basic Traversal

=== "Rust"

    ```rust
    let session = db.session();

    // Find all people that Alice knows
    let results = session.query(r#"
        MATCH (alice:Person {name: 'Alice'})-[:KNOWS]->(friend:Person)
        RETURN friend.name AS name
    "#).await?;

    // Find friends of friends
    let results = session.query(r#"
        MATCH (alice:Person {name: 'Alice'})-[:KNOWS*2]->(fof:Person)
        WHERE fof.name <> 'Alice'
        RETURN DISTINCT fof.name AS name
    "#).await?;

    // Variable-length paths (1 to 3 hops)
    let results = session.query(r#"
        MATCH path = (alice:Person {name: 'Alice'})-[:KNOWS*1..3]->(other:Person)
        RETURN other.name AS name, length(path) AS distance
    "#).await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Find all people that Alice knows
    results = session.query("""
        MATCH (alice:Person {name: 'Alice'})-[:KNOWS]->(friend:Person)
        RETURN friend.name AS name
    """)

    # Find friends of friends
    results = session.query("""
        MATCH (alice:Person {name: 'Alice'})-[:KNOWS*2]->(fof:Person)
        WHERE fof.name <> 'Alice'
        RETURN DISTINCT fof.name AS name
    """)

    # Variable-length paths (1 to 3 hops)
    results = session.query("""
        MATCH path = (alice:Person {name: 'Alice'})-[:KNOWS*1..3]->(other:Person)
        RETURN other.name AS name, length(path) AS distance
    """)
    ```

### Aggregations

=== "Rust"

    ```rust
    let session = db.session();

    // Count friends per person
    let results = session.query(r#"
        MATCH (p:Person)-[:KNOWS]->(friend:Person)
        RETURN p.name AS person, COUNT(friend) AS friend_count
        ORDER BY friend_count DESC
    "#).await?;

    // Average age by company
    let results = session.query(r#"
        MATCH (p:Person)-[:WORKS_AT]->(c:Company)
        RETURN c.name AS company, AVG(p.age) AS avg_age, COUNT(p) AS employees
    "#).await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Count friends per person
    results = session.query("""
        MATCH (p:Person)-[:KNOWS]->(friend:Person)
        RETURN p.name AS person, COUNT(friend) AS friend_count
        ORDER BY friend_count DESC
    """)

    # Average age by company
    results = session.query("""
        MATCH (p:Person)-[:WORKS_AT]->(c:Company)
        RETURN c.name AS company, AVG(p.age) AS avg_age, COUNT(p) AS employees
    """)
    ```

---

## Transactions

Group multiple operations into atomic transactions.

### Explicit Transactions

=== "Rust"

    ```rust
    let session = db.session();

    // Begin transaction
    let tx = session.tx().await?;

    // Execute operations
    tx.execute("CREATE (p:Person {name: 'Carol', age: 28})").await?;
    tx.execute("CREATE (p:Person {name: 'Dave', age: 32})").await?;
    tx.execute(r#"
        MATCH (c:Person {name: 'Carol'}), (d:Person {name: 'Dave'})
        CREATE (c)-[:KNOWS]->(d)
    "#).await?;

    // Commit (or rollback on error)
    tx.commit().await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Begin transaction
    tx = session.tx()

    try:
        # Execute operations
        tx.execute("CREATE (p:Person {name: 'Carol', age: 28})")
        tx.execute("CREATE (p:Person {name: 'Dave', age: 32})")
        tx.execute("""
            MATCH (c:Person {name: 'Carol'}), (d:Person {name: 'Dave'})
            CREATE (c)-[:KNOWS]->(d)
        """)

        # Commit
        tx.commit()
    except Exception as e:
        # Rollback on error
        tx.rollback()
        raise e
    ```

### Transaction Context Manager

=== "Rust"

    ```rust
    let session = db.session();

    // Use explicit tx for auto-rollback on error
    let tx = session.tx().await?;
    tx.execute("CREATE (a:Person {name: 'Eve', age: 26})").await?;
    tx.execute("CREATE (b:Person {name: 'Frank', age: 29})").await?;
    tx.execute(r#"
        MATCH (e:Person {name: 'Eve'}), (f:Person {name: 'Frank'})
        CREATE (e)-[:KNOWS]->(f)
    "#).await?;
    tx.commit().await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Use as context manager for auto-rollback on error
    with session.tx() as tx:
        tx.execute("CREATE (a:Person {name: 'Eve', age: 26})")
        tx.execute("CREATE (b:Person {name: 'Frank', age: 29})")
        tx.execute("""
            MATCH (e:Person {name: 'Eve'}), (f:Person {name: 'Frank'})
            CREATE (e)-[:KNOWS]->(f)
        """)
        tx.commit()
    ```

---

## Vector Search

Store and search vector embeddings for semantic similarity.

The examples call `compute_embedding`, which stands for your embedding model. This substitute only counts letters, so its results mean little, but the examples run with it:

=== "Rust"

    ```rust
    fn compute_embedding(text: &str) -> Vec<f32> {
        let mut vector = vec![0.0_f32; 384];
        for byte in text.to_lowercase().bytes() {
            vector[byte as usize] += 1.0;
        }
        vector
    }
    ```

=== "Python"

    ```python
    def compute_embedding(text):
        vector = [0.0] * 384
        for byte in text.lower().encode():
            vector[byte] += 1.0
        return vector
    ```

### Setting Up Vector Properties

=== "Rust"

    ```rust
    // Add vector property to schema
    db.schema()
        .label("Article")
            .property("title", DataType::String)
            .property("content", DataType::String)
            .vector("embedding", 384)  // 384 dimensions
            .index("embedding", IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::HnswSq { m: 16, ef_construction: 200, partitions: None },
                metric: VectorMetric::Cosine,
                embedding: None,
            }))
        .apply()
        .await?;
    ```

=== "Python"

    ```python
    # Add vector property and index via schema builder
    (
        db.schema()
        .label("Article")
        .property("title", "string")
        .property("content", "string")
        .vector("embedding", 384)
        .index("embedding", {"type": "vector", "metric": "cosine"})
        .apply()
    )
    ```

### Inserting Vectors

=== "Rust"

    ```rust
    let session = db.session();
    let tx = session.tx().await?;

    // Insert document with embedding
    let embedding: Vec<f32> = compute_embedding("Machine learning fundamentals");

    tx.execute_with(r#"
        CREATE (d:Article {
            title: $title,
            content: $content,
            embedding: $embedding
        })
    "#)
        .param("title", "ML Basics")
        .param("content", "Machine learning fundamentals...")
        .param("embedding", embedding)
        .run()
        .await?;

    tx.commit().await?;
    ```

=== "Python"

    ```python
    session = db.session()
    tx = session.tx()

    # Insert document with embedding
    embedding = compute_embedding("Machine learning fundamentals")

    tx.execute_with("""
        CREATE (d:Article {
            title: $title,
            content: $content,
            embedding: $embedding
        })
    """).param("title", "ML Basics") \
       .param("content", "Machine learning fundamentals...") \
       .param("embedding", embedding) \
       .run()

    tx.commit()
    ```

### Searching Vectors

=== "Rust"

    ```rust
    let session = db.session();
    let query_vec = compute_embedding("deep learning neural networks");

    // Vector search via Cypher (procedure)
    let results = session.query_with(r#"
        CALL uni.vector.query('Article', 'embedding', $vec, 10)
        YIELD node, distance
        RETURN node.title AS title, distance
        ORDER BY distance
    "#)
        .param("vec", query_vec.clone())
        .fetch_all()
        .await?;

    // Vector search via Cypher (operator)
    let results = session.query_with(r#"
        MATCH (d:Article)
        WHERE d.embedding ~= $vec
        RETURN d.title AS title, d._score AS score
        ORDER BY score DESC
        LIMIT 10
    "#)
        .param("vec", query_vec)
        .fetch_all()
        .await?;
    ```

=== "Python"

    ```python
    session = db.session()
    query_vec = compute_embedding("deep learning neural networks")

    # Vector search via Cypher (procedure)
    results = session.query_with("""
        CALL uni.vector.query('Article', 'embedding', $vec, 10)
        YIELD node, distance
        RETURN node.title AS title, distance
        ORDER BY distance
    """).param("vec", query_vec).fetch_all()

    for row in results:
        print(f"{row['title']}: {row['distance']:.4f}")

    # Vector search via Cypher (operator)
    results = session.query_with("""
        MATCH (d:Article)
        WHERE d.embedding ~= $vec
        RETURN d.title AS title, d._score AS score
        ORDER BY score DESC
        LIMIT 10
    """).param("vec", query_vec).fetch_all()
    ```

---

## Bulk Loading

For large datasets, use the bulk writer for efficient loading.

=== "Rust"

    ```rust
    let session = db.session();
    let tx = session.tx().await?;

    // Create bulk writer with deferred indexing
    let mut bulk = tx.bulk_writer()
        .defer_vector_indexes(true)
        .defer_scalar_indexes(true)
        .batch_size(50_000)
        .on_progress(|p| {
            println!("{:?}: {} rows processed", p.phase, p.rows_processed);
        })
        .build()?;

    // Insert vertices in bulk
    let people: Vec<HashMap<String, Value>> = (0..100_000)
        .map(|i| HashMap::from([
            ("name".to_string(), Value::from(format!("Person-{}", i))),
            ("age".to_string(), Value::from(20 + i % 50)),
        ]))
        .collect();

    let vids = bulk.insert_vertices("Person", people).await?;

    // Insert edges in bulk (src_vid, dst_vid, properties)
    let edges: Vec<EdgeData> = vids.windows(2)
        .map(|pair| EdgeData {
            src_vid: pair[0],
            dst_vid: pair[1],
            properties: HashMap::from([("since".to_string(), Value::from(2024))]),
        })
        .collect();

    bulk.insert_edges("KNOWS", edges).await?;

    // Commit and rebuild indexes
    let stats = bulk.commit().await?;
    tx.commit().await?;
    println!(
        "Loaded {} vertices, {} edges in {:?}",
        stats.vertices_inserted, stats.edges_inserted, stats.duration
    );
    ```

=== "Python"

    ```python
    session = db.session()
    tx = session.tx()

    # Create bulk writer with configuration
    writer = (
        tx.bulk_writer()
        .batch_size(50_000)
        .build()
    )

    # Insert vertices in bulk
    people = [
        {"name": f"Person-{i}", "age": 20 + i % 50}
        for i in range(100_000)
    ]

    vids = writer.insert_vertices("Person", people)

    # Insert edges in bulk (src_vid, dst_vid, properties)
    edges = [
        (vids[i], vids[i + 1], {"since": 2024})
        for i in range(len(vids) - 1)
    ]

    writer.insert_edges("KNOWS", edges)

    # Commit and rebuild indexes
    stats = writer.commit()
    tx.commit()
    print(f"Loaded {stats.vertices_inserted} vertices, {stats.edges_inserted} edges")
    ```

---

## Sessions

Sessions provide scoped context for multi-tenant queries and are the primary scope for reads. Every statement of a session sees its parameters as `$session.<key>`: queries, Locy programs, prepared statements, and what runs in a transaction of the session.

=== "Rust"

    ```rust
    // Create session and set tenant context
    let session = db.session();
    session.params().set("tenant_id", "acme-corp");
    session.params().set("user_id", "user-123");

    // All queries see session parameters as $session.<key>
    let results = session.query(r#"
        MATCH (d:Document)
        WHERE d.tenant_id = $session.tenant_id
        RETURN d.title AS title
    "#).await?;

    // Query with additional parameters
    let results = session.query_with(r#"
        MATCH (d:Document)
        WHERE d.tenant_id = $session.tenant_id
          AND d.status = $status
        RETURN d.title AS title
    "#)
        .param("status", "published")
        .fetch_all()
        .await?;

    // Read session variable
    let tenant = session.params().get("tenant_id");
    ```

=== "Python"

    ```python
    # Create session and set tenant context
    session = db.session()
    session.params().set("tenant_id", "acme-corp")
    session.params().set("user_id", "user-123")

    # Queries see session parameters as $session.<key>
    results = session.query("""
        MATCH (d:Document)
        WHERE d.tenant_id = $session.tenant_id
        RETURN d.title AS title
    """)

    # Read session variable
    tenant = session.params().get("tenant_id")
    print(f"Tenant: {tenant}")
    ```

---

## EXPLAIN and PROFILE

Analyze query execution plans.

=== "Rust"

    ```rust
    let session = db.session();

    // Get query plan without executing
    let plan = session.query_with("MATCH (p:Person) WHERE p.age > 25 RETURN p.name").explain().await?;
    println!("Plan:\n{}", plan.plan_text);
    println!("Estimated cost: {}", plan.cost_estimates.estimated_cost);

    // Execute with profiling
    let (results, profile) = session.query_with("MATCH (p:Person) WHERE p.age > 25 RETURN p.name").profile().await?;
    println!("Total time: {}ms", profile.total_time_ms);
    println!("Peak memory: {} bytes", profile.peak_memory_bytes);
    ```

=== "Python"

    ```python
    session = db.session()

    # Get query plan without executing
    plan = session.query_with("MATCH (p:Person) WHERE p.age > 25 RETURN p.name AS name").explain()
    print(f"Plan:\n{plan.plan_text}")
    print(f"Estimated cost: {plan.cost_estimates['estimated_cost']}")

    # Execute with profiling
    results, profile = session.query_with("MATCH (p:Person) WHERE p.age > 25 RETURN p.name AS name").profile()
    print(f"Total time: {profile.total_time_ms}ms")
    print(f"Peak memory: {profile.peak_memory_bytes} bytes")
    ```

---

## Time Travel Queries

Access historical database states using Cypher clauses.

=== "Rust"

    ```rust
    // A snapshot keeps the state of the database under an id
    let snapshot_id = db.create_snapshot("before-cleanup").await?;

    let session = db.session();

    // Query a specific snapshot by ID. The clause takes a literal string.
    let results = session.query(&format!(r#"
        MATCH (n:Person)
        RETURN n.name AS name
        VERSION AS OF '{snapshot_id}'
    "#)).await?;

    // Query the snapshot that was current at a point in time (here the newest)
    let results = session.query(r#"
        MATCH (n:Person)
        RETURN n.name AS name
        TIMESTAMP AS OF '2030-01-01T00:00:00Z'
    "#).await?;
    ```

=== "Python"

    ```python
    # A snapshot keeps the state of the database under an id
    snapshot_id = db.create_snapshot("before-cleanup")

    session = db.session()

    # Query a specific snapshot by ID. The clause takes a literal string.
    results = session.query(f"""
        MATCH (n:Person)
        RETURN n.name AS name
        VERSION AS OF '{snapshot_id}'
    """)

    # Query the snapshot that was current at a point in time (here the newest)
    results = session.query("""
        MATCH (n:Person)
        RETURN n.name AS name
        TIMESTAMP AS OF '2030-01-01T00:00:00Z'
    """)
    ```

An id that no snapshot has, or a time before the first snapshot, is an error.

---

## Graph Algorithms

Run built-in graph algorithms.

### PageRank

=== "Rust"

    ```rust
    let session = db.session();

    // Via Cypher
    let results = session.query(r#"
        CALL algo.pageRank(['Person'], ['KNOWS'])
        YIELD nodeId, score
        RETURN nodeId, score
        ORDER BY score DESC
        LIMIT 10
    "#).await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # PageRank via Cypher
    results = session.query("""
        CALL algo.pageRank(['Person'], ['KNOWS'])
        YIELD nodeId, score
        RETURN nodeId, score
        ORDER BY score DESC
        LIMIT 10
    """)

    for row in results:
        print(f"Node: {row['nodeId']}, Score: {row['score']:.6f}")
    ```

### Weakly Connected Components

=== "Rust"

    ```rust
    let session = db.session();

    // WCC via Cypher
    let results = session.query(r#"
        CALL algo.wcc(['Person'], ['KNOWS'])
        YIELD nodeId, componentId
        RETURN componentId, COUNT(*) AS size
        ORDER BY size DESC
    "#).await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # WCC via Cypher
    results = session.query("""
        CALL algo.wcc(['Person'], ['KNOWS'])
        YIELD nodeId, componentId
        RETURN componentId, COUNT(*) AS size
        ORDER BY size DESC
    """)

    print(f"Found {len(results)} components")
    for row in results[:5]:
        print(f"Component {row['componentId']}: {row['size']} nodes")
    ```

### Community Detection

=== "Rust"

    ```rust
    let session = db.session();

    // Louvain community detection via Cypher
    let results = session.query(r#"
        CALL algo.louvain(['Person'], ['KNOWS'])
        YIELD nodeId, communityId
        RETURN communityId, COUNT(*) AS size
        ORDER BY size DESC
        LIMIT 10
    "#).await?;
    ```

=== "Python"

    ```python
    session = db.session()

    # Louvain community detection
    results = session.query("""
        CALL algo.louvain(['Person'], ['KNOWS'])
        YIELD nodeId, communityId
        RETURN communityId, COUNT(*) AS size
        ORDER BY size DESC
        LIMIT 10
    """)

    for row in results:
        print(f"Community {row['communityId']}: {row['size']} members")
    ```

---

## Error Handling

Handle errors appropriately in your application.

=== "Rust"

    ```rust
    use uni_db::*;

    let session = db.session();
    match session.query("INVALID CYPHER").await {
        Ok(results) => {
            // Process results
        }
        Err(UniError::Parse { message, line, column, .. }) => {
            eprintln!(
                "Syntax error at {}:{}: {}",
                line.unwrap_or(0),
                column.unwrap_or(0),
                message
            );
        }
        Err(UniError::Query { message, .. }) => {
            eprintln!("Query execution error: {}", message);
        }
        Err(UniError::Timeout { timeout_ms }) => {
            eprintln!("Query timed out after {}ms", timeout_ms);
        }
        Err(e) => {
            eprintln!("Error: {}", e);
        }
    }
    ```

=== "Python"

    ```python
    import uni_db

    session = db.session()
    try:
        results = session.query("INVALID CYPHER")
    except uni_db.UniParseError as e:
        print(f"Syntax error: {e}")
    except uni_db.UniQueryError as e:
        print(f"Query execution error: {e}")
    except uni_db.UniTimeoutError as e:
        print(f"Query timed out: {e}")
    except uni_db.UniError as e:
        print(f"Error: {e}")
    ```

---

## Complete Example: Social Network

Here's a complete example building a simple social network application. It is a program of its own.

=== "Rust"

    ```rust
    use uni_db::*;
    use std::collections::HashMap;

    #[tokio::main]
    async fn main() -> Result<()> {
        // Create database
        let db = Uni::open("./social-network")
            .config(UniConfig {
                cache_size: 512 * 1024 * 1024,
                ..Default::default()
            })
            .build()
            .await?;

        // Define schema
        db.schema()
            .label("User")
                .property("username", DataType::String)
                .property("email", DataType::String)
                .property("joined", DataType::Int32)
                .index("username", IndexType::Scalar(ScalarType::BTree))
            .label("Post")
                .property("content", DataType::String)
                .property("timestamp", DataType::Int64)
            .edge_type("FOLLOWS", &["User"], &["User"])
            .edge_type("POSTED", &["User"], &["Post"])
            .edge_type("LIKES", &["User"], &["Post"])
            .apply()
            .await?;

        let session = db.session();

        // Create users
        let tx = session.tx().await?;
        tx.execute("CREATE (u:User {username: 'alice', email: 'alice@example.com', joined: 2023})").await?;
        tx.execute("CREATE (u:User {username: 'bob', email: 'bob@example.com', joined: 2023})").await?;
        tx.execute("CREATE (u:User {username: 'carol', email: 'carol@example.com', joined: 2024})").await?;

        // Create follow relationships
        tx.execute(r#"
            MATCH (a:User {username: 'alice'}), (b:User {username: 'bob'})
            CREATE (a)-[:FOLLOWS]->(b)
        "#).await?;
        tx.execute(r#"
            MATCH (b:User {username: 'bob'}), (c:User {username: 'carol'})
            CREATE (b)-[:FOLLOWS]->(c)
        "#).await?;

        // Create posts
        tx.execute(r#"
            MATCH (b:User {username: 'bob'})
            CREATE (b)-[:POSTED]->(p:Post {content: 'Hello world!', timestamp: 1704067200000})
        "#).await?;
        tx.commit().await?;

        // Query: Get user's feed (posts from people they follow)
        let feed = session.query_with(r#"
            MATCH (me:User {username: $username})-[:FOLLOWS]->(friend:User)-[:POSTED]->(post:Post)
            RETURN friend.username AS author, post.content AS content, post.timestamp AS ts
            ORDER BY post.timestamp DESC
            LIMIT 20
        "#)
            .param("username", "alice")
            .fetch_all()
            .await?;

        println!("Alice's Feed:");
        for row in feed.rows() {
            println!("  @{}: {}",
                row.get::<String>("author")?,
                row.get::<String>("content")?
            );
        }

        // Query: Suggest friends (friends of friends not already following)
        let suggestions = session.query_with(r#"
            MATCH (me:User {username: $username})-[:FOLLOWS*2]->(suggestion:User)
            WHERE NOT (me)-[:FOLLOWS]->(suggestion)
              AND suggestion.username <> $username
            RETURN DISTINCT suggestion.username AS username, COUNT(*) AS mutual
            ORDER BY mutual DESC
            LIMIT 5
        "#)
            .param("username", "alice")
            .fetch_all()
            .await?;

        println!("\nFriend Suggestions:");
        for row in suggestions.rows() {
            println!("  @{} ({} mutual)",
                row.get::<String>("username")?,
                row.get::<i64>("mutual")?
            );
        }

        // Run PageRank to find influential users
        let influential = session.query(r#"
            CALL algo.pageRank(['User'], ['FOLLOWS'])
            YIELD nodeId, score
            MATCH (u:User) WHERE id(u) = nodeId
            RETURN u.username AS username, score
            ORDER BY score DESC
            LIMIT 5
        "#).await?;

        println!("\nMost Influential Users:");
        for row in influential.rows() {
            println!("  @{}: {:.4}",
                row.get::<String>("username")?,
                row.get::<f64>("score")?
            );
        }

        Ok(())
    }
    ```

=== "Python"

    <!-- doc-run: fresh -->
    ```python
    import uni_db

    def main():
        # Create database
        db = uni_db.UniBuilder.open("./social-network") \
            .cache_size(512 * 1024 * 1024) \
            .build()

        # Define schema
        (
            db.schema()
            .label("User")
            .property("username", "string")
            .property("email", "string")
            .property("joined", "int")
            .index("username", "btree")
            .done()
            .label("Post")
            .property("content", "string")
            .property("timestamp", "int")
            .done()
            .edge_type("FOLLOWS", ["User"], ["User"])
            .done()
            .edge_type("POSTED", ["User"], ["Post"])
            .done()
            .edge_type("LIKES", ["User"], ["Post"])
            .done()
            .apply()
        )

        session = db.session()

        # Create users in transaction
        with session.tx() as tx:
            tx.execute("CREATE (u:User {username: 'alice', email: 'alice@example.com', joined: 2023})")
            tx.execute("CREATE (u:User {username: 'bob', email: 'bob@example.com', joined: 2023})")
            tx.execute("CREATE (u:User {username: 'carol', email: 'carol@example.com', joined: 2024})")

            # Create follow relationships
            tx.execute("""
                MATCH (a:User {username: 'alice'}), (b:User {username: 'bob'})
                CREATE (a)-[:FOLLOWS]->(b)
            """)
            tx.execute("""
                MATCH (b:User {username: 'bob'}), (c:User {username: 'carol'})
                CREATE (b)-[:FOLLOWS]->(c)
            """)

            # Create posts
            tx.execute("""
                MATCH (b:User {username: 'bob'})
                CREATE (b)-[:POSTED]->(p:Post {content: 'Hello world!', timestamp: 1704067200000})
            """)

            tx.commit()

        # Query: Get user's feed
        feed = session.query_with("""
            MATCH (me:User {username: $username})-[:FOLLOWS]->(friend:User)-[:POSTED]->(post:Post)
            RETURN friend.username AS author, post.content AS content, post.timestamp AS ts
            ORDER BY post.timestamp DESC
            LIMIT 20
        """).param("username", "alice").fetch_all()

        print("Alice's Feed:")
        for row in feed:
            print(f"  @{row['author']}: {row['content']}")

        # Query: Suggest friends
        suggestions = session.query_with("""
            MATCH (me:User {username: $username})-[:FOLLOWS*2]->(suggestion:User)
            WHERE NOT (me)-[:FOLLOWS]->(suggestion)
              AND suggestion.username <> $username
            RETURN DISTINCT suggestion.username AS username, COUNT(*) AS mutual
            ORDER BY mutual DESC
            LIMIT 5
        """).param("username", "alice").fetch_all()

        print("\nFriend Suggestions:")
        for row in suggestions:
            print(f"  @{row['username']} ({row['mutual']} mutual)")

        # Run PageRank
        influential = session.query("""
            CALL algo.pageRank(['User'], ['FOLLOWS'])
            YIELD nodeId, score
            MATCH (u:User) WHERE id(u) = nodeId
            RETURN u.username AS username, score
            ORDER BY score DESC
            LIMIT 5
        """)

        print("\nMost Influential Users:")
        for row in influential:
            print(f"  @{row['username']}: {row['score']:.4f}")

    main()
    ```

---

## Next Steps

You now have the foundation to build applications with Uni. Continue learning:

| Topic | Description |
|-------|-------------|
| [Cypher Querying](../guides/cypher-querying.md) | Complete query language reference |
| [Vector Search](../guides/vector-search.md) | Semantic search patterns |
| [Schema Design](../guides/schema-design.md) | Best practices for graph modeling |
| [Performance Tuning](../guides/performance-tuning.md) | Optimization techniques |
| [Rust API Reference](../reference/rust-api.md) | Complete Rust API docs |
| [Upgrading](../guides/upgrading.md) | What to check when you move to a new release |
| [Python API Reference](../reference/python-api.md) | Complete Python API docs |
