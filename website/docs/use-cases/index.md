# Use Cases

Explore common architectures and solutions built with Uni.

<div class="feature-grid">

<div class="feature-card">

### [RAG & Knowledge Graphs](rag-knowledge-graph.md)
Combine vector retrieval with graph traversal for smarter AI context.

</div>

<div class="feature-card">

### [Real-Time Fraud Detection](fraud-detection.md)
High-velocity ingestion and low-latency pattern matching to stop fraud.

</div>

<div class="feature-card">

### [Recommendation Engines](recommendation-engine.md)
Hybrid vector/graph scoring for personalized product and content discovery.

</div>

<div class="feature-card">

### [Supply Chain & BOM](supply-chain.md)
Recursive analysis and document storage for complex component hierarchies.

</div>

</div>

## Common Themes

Uni excels in scenarios that require:

1.  **Multiple Data Models**: You need Graph for relationships and Vector for similarity.
2.  **Low Latency**: You need to follow many relationships in one query, without a relational JOIN per hop.
3.  **Simplified Stack**: You want to avoid maintaining a separate vector DB and graph DB.
4.  **High Ingest**: You need to handle real-time write streams without locking readers.
