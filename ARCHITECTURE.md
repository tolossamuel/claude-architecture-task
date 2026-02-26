# Document Processing SaaS Platform - High-Level Architecture

## 1. Requirements Summary

| Requirement | Specification |
|---|---|
| Document Size | Up to 2 GB per upload |
| Operations | Validation, ML Processing, Information Extraction, Storage |
| Notification | Webhook-based async notification on completion |
| Concurrency | 100K concurrent users |
| Availability | 99.9% (max ~8.76 hours downtime/year) |
| Cross-cutting | High security, reliability, scalability, cost efficiency |

---

## 2. Architecture Overview

```
                           ┌─────────────────────────────────────┐
                           │          CDN / Edge Layer            │
                           │   (CloudFront / Cloudflare)          │
                           └──────────────┬──────────────────────┘
                                          │
                           ┌──────────────▼──────────────────────┐
                           │     Global Load Balancer (L7)        │
                           │   (ALB / NLB, multi-AZ)              │
                           │   Rate Limiting, WAF, DDoS Shield    │
                           └──────────────┬──────────────────────┘
                                          │
               ┌──────────────────────────┼──────────────────────────┐
               │                          │                          │
    ┌──────────▼─────────┐   ┌────────────▼──────────┐   ┌──────────▼─────────┐
    │   API Gateway       │   │   Upload Service       │   │   Webhook Service   │
    │   (Auth, Routing,   │   │   (Presigned URLs,     │   │   (Notification     │
    │    Throttling)      │   │    Multipart Upload)   │   │    Delivery)        │
    └──────────┬─────────┘   └────────────┬──────────┘   └──────────┬─────────┘
               │                          │                          │
               │              ┌───────────▼───────────┐              │
               │              │   Object Storage       │              │
               │              │   (S3 / GCS)           │              │
               │              │   Raw + Processed Docs │              │
               │              └───────────┬───────────┘              │
               │                          │ Event Trigger            │
               │              ┌───────────▼───────────┐              │
               │              │   Message Queue         │              │
               │              │   (SQS / Kafka)         │◄─────────────┘
               │              └───────────┬───────────┘
               │                          │
               │         ┌────────────────┼────────────────┐
               │         │                │                │
               │  ┌──────▼──────┐  ┌──────▼──────┐  ┌─────▼───────┐
               │  │ Validation   │  │  ML Pipeline │  │ Extraction   │
               │  │ Workers      │  │  Workers     │  │ Workers      │
               │  │ (K8s Pods)   │  │ (K8s+GPU)    │  │ (K8s Pods)   │
               │  └──────┬──────┘  └──────┬──────┘  └─────┬───────┘
               │         │                │                │
               │         └────────────────┼────────────────┘
               │                          │
               │              ┌───────────▼───────────┐
               │              │   Results Database      │
               │              │   (PostgreSQL + Redis)  │
               │              └───────────┬───────────┘
               │                          │
               │              ┌───────────▼───────────┐
               │              │   Webhook Dispatcher    │
               │              │   (Async, Retry Logic)  │
               │              └─────────────────────────┘
```

---

## 3. Component Design

### 3.1 Ingress & API Layer

```
Client ──► CDN (static assets, TLS termination)
       ──► WAF (OWASP rules, rate limiting, geo-blocking)
       ──► L7 Load Balancer (multi-AZ, health checks)
       ──► API Gateway (auth, routing, request validation, throttling)
```

**Key decisions:**
- **API Gateway** (e.g., Kong, AWS API Gateway) handles authentication (JWT/OAuth2), rate limiting (per-user token bucket), and request routing.
- **WAF + DDoS protection** at the edge blocks malicious traffic before it hits application services.
- **Multi-AZ load balancing** distributes traffic across at least 3 availability zones.

#### 3.1.1 API Versioning Strategy

```
https://api.platform.com/v1/documents
https://api.platform.com/v2/documents

Header-based (alternative):
Accept: application/vnd.platform.v1+json
```

| Policy | Detail |
|---|---|
| Versioning scheme | URI path prefix (`/v1/`, `/v2/`) — simple, cacheable, explicit |
| Deprecation window | Minimum 6 months with `Sunset` header and migration guide |
| Concurrent versions | Maximum 2 active versions at any time |
| Breaking change definition | Field removal, type change, semantic change, required field addition |
| Non-breaking changes | New optional fields, new endpoints, new enum values (additive) |

Non-breaking changes are added to the current version without bumping. Breaking changes require a new version and trigger the deprecation clock on the previous version.

#### 3.1.2 Rate Limiting (Per-Tenant Tiered)

```
┌──────────────────────────────────────────────────────────────┐
│                  Rate Limiting Architecture                    │
│                                                                │
│  Request ──► API Gateway ──► Redis (token bucket state)        │
│                    │                                           │
│              Check: tenant_id + plan_tier                      │
│              Algorithm: Sliding window log (Redis ZSET)        │
│                    │                                           │
│              ┌─────▼──────────────────────────────────────┐    │
│              │  Tier Limits                                │    │
│              │  ┌──────────┬─────────┬───────────────────┐│    │
│              │  │   Free   │  Pro    │   Enterprise      ││    │
│              │  ├──────────┼─────────┼───────────────────┤│    │
│              │  │ 100/min  │ 1K/min  │  10K/min          ││    │
│              │  │ 10 uploads│100 up. │  Unlimited uploads ││    │
│              │  │  /day    │  /day   │  /day (fair-use)   ││    │
│              │  │ 500MB max│ 2GB max │  2GB max           ││    │
│              │  │ 5 webhooks│50 wh.  │  Unlimited wh.    ││    │
│              │  └──────────┴─────────┴───────────────────┘│    │
│              └────────────────────────────────────────────┘    │
│                                                                │
│  Response headers (always returned):                           │
│  X-RateLimit-Limit: 1000                                       │
│  X-RateLimit-Remaining: 847                                    │
│  X-RateLimit-Reset: 1708862460                                 │
│  Retry-After: 30  (on 429 only)                                │
└──────────────────────────────────────────────────────────────┘
```

**Why sliding window log over fixed window:** Fixed windows allow burst traffic at window boundaries (2x the limit in a short burst). The sliding window log in Redis (using sorted sets with timestamps) provides accurate rate accounting without boundary spikes, at the cost of slightly more Redis memory (~200 bytes per request entry, entries expire after the window).

### 3.2 Upload Service (Handling 2 GB Files)

Large file uploads are the most critical path. Direct upload to the application server is not feasible at this scale.

```
┌────────┐         ┌──────────────┐         ┌──────────────┐
│ Client │──(1)───►│ Upload API   │──(2)───►│ Object Store │
│        │         │ (presigned   │         │ (S3)         │
│        │──(3)──────────────────────────────►│              │
│        │         │ URL generator)│         │              │
└────────┘         └──────────────┘         └──────┬───────┘
                                                    │ (4) S3 Event
                                              ┌─────▼──────┐
                                              │ Message     │
                                              │ Queue       │
                                              └────────────┘
```

**Flow:**
1. Client requests upload → Upload API authenticates and generates a **presigned URL** (S3) or **resumable upload URI** (GCS).
2. The presigned URL is configured with size limits, content-type restrictions, and expiry.
3. Client uploads **directly to object storage** using multipart upload (bypasses application servers entirely).
4. Object storage emits an event (S3 Event Notification) to the message queue on upload completion.

**Why this approach:**
- Application servers never handle raw file bytes → no memory/bandwidth bottleneck.
- Multipart upload supports resume on failure (critical for 2 GB files on unreliable networks).
- Presigned URLs enforce authorization without exposing storage credentials to the client.
- Horizontal scaling of the Upload API is trivial since it only generates URLs.

#### 3.2.1 Chunked Upload and Resumability Protocol

For 2 GB files, network interruptions are expected. The upload must be resumable without restarting from scratch.

```
Client                        Upload API                    S3
  │                               │                          │
  │  1. POST /uploads             │                          │
  │  {filename, size, sha256}     │                          │
  │ ─────────────────────────────►│                          │
  │                               │  CreateMultipartUpload   │
  │                               │─────────────────────────►│
  │                               │  {upload_id}             │
  │  2. {upload_id,               │◄─────────────────────────│
  │      part_size: 100MB,        │                          │
  │      total_parts: 20,         │                          │
  │      presigned_urls: [...]}   │                          │
  │ ◄─────────────────────────────│                          │
  │                               │                          │
  │  3. PUT part_url[0]           │                          │
  │     (bytes 0-104857599)       │                          │
  │ ──────────────────────────────────────────────────────►  │
  │  ETag: "abc123"               │                          │
  │ ◄──────────────────────────────────────────────────────  │
  │                               │                          │
  │  ... (repeat for each part)   │                          │
  │                               │                          │
  │  == NETWORK FAILURE ==        │                          │
  │                               │                          │
  │  4. GET /uploads/{upload_id}  │                          │
  │     /status                   │                          │
  │ ─────────────────────────────►│  ListParts               │
  │                               │─────────────────────────►│
  │  5. {completed_parts: [0..11],│◄─────────────────────────│
  │      remaining: [12..19]}     │                          │
  │ ◄─────────────────────────────│                          │
  │                               │                          │
  │  6. Resume from part 12...    │                          │
  │ ──────────────────────────────────────────────────────►  │
  │                               │                          │
  │  7. POST /uploads/{upload_id} │                          │
  │     /complete                 │                          │
  │     {parts: [{num, etag}...]} │                          │
  │ ─────────────────────────────►│  CompleteMultipartUpload │
  │                               │─────────────────────────►│
  │                               │                          │
  │  8. {document_id, status:     │                          │
  │      "processing"}            │                          │
  │ ◄─────────────────────────────│                          │
```

**Implementation details:**

| Parameter | Value | Rationale |
|---|---|---|
| Part size | 100 MB | Balance between progress granularity and request overhead. 2GB / 100MB = 20 parts. |
| Max parts | 10,000 | S3 limit. 100MB parts × 10K = 1TB theoretical max (far exceeds our 2GB limit). |
| Presigned URL expiry | 6 hours | Long enough for slow connections; short enough to limit abuse. |
| Upload timeout | 24 hours | Incomplete multipart uploads are auto-aborted after 24h via S3 lifecycle rule. |
| Integrity | Per-part Content-MD5 header + final SHA-256 verification | Detects corruption per-chunk and for the complete file. |

**Client SDK expectations:** The platform provides client SDKs (JS, Python, Go) that handle chunking, retry, and resume automatically. The SDK tracks completed parts locally and calls the status endpoint to reconcile after any interruption.

**Duplicate upload detection:**

```
1. Client provides SHA-256 hash of complete file in initial POST /uploads request
2. Upload API checks hash against existing documents for this tenant:
   - If match found and document is COMPLETED: return existing document_id (skip upload)
   - If match found and document is PROCESSING: return existing upload status
   - If no match: proceed with new upload
3. Final SHA-256 is verified server-side after upload completes (S3 object checksum)
4. If server-side hash doesn't match declared hash → upload rejected, document marked INVALID
```

This deduplication saves storage cost and processing time for re-uploaded documents.

### 3.3 Document Processing Pipeline (Event-Driven)

```
                    ┌─────────────────────────────────────────────┐
                    │            Processing Orchestrator           │
                    │         (Step Functions / Temporal)          │
                    └──────┬──────────┬──────────────┬────────────┘
                           │          │              │
                    Stage 1│   Stage 2│       Stage 3│
                           │          │              │
                    ┌──────▼───┐ ┌────▼─────┐ ┌─────▼──────┐
                    │Validation│ │ML Pipeline│ │ Extraction  │
                    │          │ │           │ │ & Storage   │
                    │- Format  │ │- OCR      │ │- Structured │
                    │- Schema  │ │- NLP/NER  │ │  data parse │
                    │- Virus   │ │- Classif. │ │- DB write   │
                    │  scan    │ │- Custom   │ │- Index      │
                    │- Size    │ │  models   │ │             │
                    └──────┬───┘ └────┬─────┘ └─────┬──────┘
                           │          │              │
                           └──────────┼──────────────┘
                                      │
                              ┌───────▼────────┐
                              │ Completion Event│
                              │ → Webhook Queue │
                              └────────────────┘
```

**Orchestration choice: Workflow engine (Temporal / AWS Step Functions)**

A workflow engine manages the multi-stage pipeline because:
- Each document goes through **ordered stages** with conditional branching (e.g., validation failure skips ML).
- Built-in **retry, timeout, and dead-letter** handling per stage.
- **Visibility**: every document's processing state is queryable.
- Decouples stage implementations — each stage is an independent worker pool.

**Stage details:**

| Stage | Function | Scaling Strategy |
|---|---|---|
| **Validation** | Format check, virus scan (ClamAV), schema validation, size enforcement. See **Appendix C** for the detailed 5-gate validation subsystem design. | CPU-bound, horizontal auto-scale on queue depth |
| **ML Pipeline** | OCR, NLP, NER, classification, custom model inference | GPU workers, auto-scale on queue depth, spot/preemptible instances for cost |
| **Extraction & Storage** | Parse ML outputs into structured data, write to DB, index for search. See **Appendix D** for the detailed 6-stage extraction subsystem design (schema mapping, entity resolution, normalization, validation, transactional persistence, human review). | CPU-bound, scale on queue depth |

**Failure handling:**
- Each stage has configurable retries (exponential backoff).
- Permanent failures route to a **dead-letter queue** for manual review.
- Document status is tracked in the database throughout (PENDING → VALIDATING → PROCESSING → EXTRACTING → COMPLETED / FAILED).

#### 3.3.1 Back-Pressure and Queue Overflow Handling

When document ingestion outpaces processing capacity, the system must degrade gracefully rather than drop work or OOM.

```
┌──────────────────────────────────────────────────────────────┐
│                Back-Pressure Mechanism                         │
│                                                                │
│  Ingestion Rate ──► Queue Depth ──► Scaling Signal             │
│       │                  │                │                     │
│       │            ┌─────▼──────┐   ┌─────▼──────┐             │
│       │            │ Threshold  │   │ KEDA        │             │
│       │            │ Check      │   │ Autoscaler  │             │
│       │            └─────┬──────┘   └─────┬──────┘             │
│       │                  │                │                     │
│       │     ┌────────────┼────────────────┤                     │
│       │     │            │                │                     │
│       ▼     ▼            ▼                ▼                     │
│   ┌────────────┐  ┌────────────┐  ┌──────────────┐             │
│   │ Normal     │  │ Pressured  │  │ Overloaded   │             │
│   │ (<10K msgs)│  │ (10K-50K)  │  │ (>50K msgs)  │             │
│   │            │  │            │  │              │             │
│   │ Accept all │  │ Scale up   │  │ Scale to max │             │
│   │ uploads    │  │ workers    │  │ Throttle new │             │
│   │            │  │ Warn ops   │  │ uploads (429)│             │
│   │            │  │            │  │ Alert P1     │             │
│   └────────────┘  └────────────┘  └──────────────┘             │
│                                                                │
│  Queue overflow protection:                                     │
│  - SQS: 256KB message limit (we store only doc reference,       │
│    not content). Max 120K in-flight. Dead-letter after          │
│    5 receives.                                                  │
│  - Kafka alternative: Retention-based (7 days). Consumers       │
│    resume from last committed offset after recovery.            │
│                                                                │
│  Upload throttling (overloaded state):                          │
│  - Upload API checks queue depth before issuing presigned URL   │
│  - Returns 429 with Retry-After header                          │
│  - Client SDKs handle this with automatic retry + jitter        │
│  - Existing in-flight uploads continue unaffected               │
└──────────────────────────────────────────────────────────────┘
```

**Why queue depth, not CPU:** CPU-based autoscaling reacts too slowly for bursty workloads. Queue depth is a leading indicator — it tells you demand is outpacing supply before workers are saturated.

#### 3.3.2 Poison Message Handling

A "poison message" is a document that consistently crashes workers (e.g., a malformed file that triggers an unhandled exception in a library).

```
Message consumed ──► Worker crashes ──► Message returns to queue
                          │                    │
                    (visibility timeout)        │
                          │                    │
                    Retry #1 ──► crash ────────┤
                    Retry #2 ──► crash ────────┤
                    Retry #3 ──► crash ────────┤
                          │                    │
                    ApproximateReceiveCount > 3 │
                          │                    │
                    ┌─────▼────────────────┐   │
                    │  Dead-Letter Queue    │   │
                    │                      │   │
                    │  - Document marked    │   │
                    │    FAILED in DB       │   │
                    │  - Alert to ops team  │   │
                    │  - Webhook sent with  │   │
                    │    status: "failed"   │   │
                    │  - Manual review      │   │
                    │    dashboard entry    │   │
                    └──────────────────────┘
```

| Config | Value | Rationale |
|---|---|---|
| Max receive count | 3 | Enough retries for transient issues, fast DLQ for persistent failures |
| Visibility timeout | 5× expected processing time | Prevents other workers from grabbing a message that's still being processed |
| DLQ retention | 14 days | Long enough for ops investigation |
| Worker isolation | Each message processed in a sandboxed subprocess | A crash in document parsing doesn't take down the worker pod |

### 3.4 Data Storage Layer

```
┌───────────────────────────────────────────────────────────┐
│                     Storage Tier                          │
│                                                           │
│  ┌─────────────┐  ┌──────────────┐  ┌─────────────────┐  │
│  │ Object Store │  │  PostgreSQL   │  │  Redis Cluster  │  │
│  │ (S3/GCS)     │  │  (RDS Multi-  │  │  (ElastiCache)  │  │
│  │              │  │   AZ)         │  │                 │  │
│  │ - Raw docs   │  │ - User data   │  │ - Session cache │  │
│  │ - Processed  │  │ - Doc metadata│  │ - Rate limit    │  │
│  │   outputs    │  │ - Extracted   │  │   counters      │  │
│  │ - ML artifacts│  │   info       │  │ - Processing    │  │
│  │              │  │ - Webhook     │  │   status cache  │  │
│  │ Lifecycle:   │  │   configs     │  │                 │  │
│  │ Hot→Warm→Cold│  │              │  │                 │  │
│  └─────────────┘  └──────────────┘  └─────────────────┘  │
│                                                           │
│  ┌─────────────────────┐  ┌────────────────────────────┐  │
│  │ Elasticsearch        │  │  Blob Encryption           │  │
│  │ (optional)           │  │  (SSE-S3 / SSE-KMS)       │  │
│  │ - Full-text search   │  │  - At-rest encryption      │  │
│  │   on extracted data  │  │  - Per-tenant keys (opt.)  │  │
│  └─────────────────────┘  └────────────────────────────┘  │
└───────────────────────────────────────────────────────────┘
```

**Key decisions:**
- **Object storage** for documents (never store blobs in a relational DB). S3 lifecycle policies automatically transition old documents: Standard → Infrequent Access (30d) → Glacier (90d) for cost optimization.
- **PostgreSQL (Multi-AZ)** for relational data with read replicas for query scaling.
- **Redis cluster** for caching hot data (processing status, session tokens, rate-limit counters).
- **All data encrypted at rest** (AES-256) and **in transit** (TLS 1.3).

#### 3.4.1 Database Scaling and Read-Replica Routing

At 100K concurrent users, a single PostgreSQL primary cannot serve all read traffic. The strategy uses write/read splitting with connection pooling.

```
┌────────────────────────────────────────────────────────────┐
│                Database Topology                            │
│                                                             │
│  Application Pods                                           │
│       │                                                     │
│       ▼                                                     │
│  ┌─────────────────────┐                                    │
│  │   PgBouncer Pool    │   (Connection pooling - transaction│
│  │   (per-pod sidecar) │    mode, max 200 conns/pool)      │
│  └──────────┬──────────┘                                    │
│             │                                               │
│     ┌───────┴──────────┐                                    │
│     │                  │                                    │
│     ▼                  ▼                                    │
│  ┌──────────┐   ┌──────────────────────────────────┐        │
│  │ Primary  │   │   Read Replicas (3)              │        │
│  │ (writes) │   │   ┌────────┐┌────────┐┌────────┐ │        │
│  │          │   │   │ Rep-1  ││ Rep-2  ││ Rep-3  │ │        │
│  │ r6g.4xl │   │   │ AZ-1a  ││ AZ-1b  ││ AZ-1c  │ │        │
│  │ 16vCPU  │   │   │ r6g.2xl││ r6g.2xl││ r6g.2xl│ │        │
│  │ 128GB   │   │   └────────┘└────────┘└────────┘ │        │
│  └──────────┘   └──────────────────────────────────┘        │
│                                                             │
│  Read/Write Split:                                          │
│  - ORM-level routing (e.g., Django read_replica router,     │
│    Spring @Transactional(readOnly=true))                    │
│  - Writes: Primary only (~20% of queries)                   │
│  - Reads: Round-robin across replicas (~80% of queries)     │
│  - Replica lag monitored; queries needing strong consistency │
│    (e.g., "did my upload start?") go to primary             │
│                                                             │
│  Sharding Strategy (when single-primary writes exceed       │
│  capacity — estimated at >500K tenants):                    │
│  - Shard key: tenant_id (hash-based)                        │
│  - Implementation: Citus extension for PostgreSQL           │
│    (distributed tables, tenant-aware query routing)         │
│  - NOT needed initially — vertical scaling + read replicas  │
│    handles 100K concurrent users comfortably                │
│  - Trigger: When write latency p99 > 100ms sustained        │
└────────────────────────────────────────────────────────────┘
```

**Connection math:**
- 200 API pods × 10 connections each = 2,000 connections to PgBouncer pools
- PgBouncer pools → ~200 actual connections to Primary, ~200 to each Replica
- PostgreSQL `max_connections` = 500 per instance (with `shared_buffers` tuned for this)
- This gives 2,000 app-level connections multiplexed into ~800 real DB connections

**Why PgBouncer as sidecar, not centralized:** A centralized PgBouncer becomes a single point of failure. Per-pod sidecars distribute the pooling and eliminate a network hop. Each pod connects to its local PgBouncer over localhost.

### 3.5 Webhook Notification Service

```
┌───────────────┐     ┌──────────────┐     ┌──────────────────┐
│ Completion     │────►│ Webhook      │────►│ User's Endpoint  │
│ Event (Queue)  │     │ Dispatcher   │     │ (HTTPS)          │
└───────────────┘     │              │     └────────┬─────────┘
                      │ - HMAC sign  │              │
                      │ - TLS only   │     ┌────────▼─────────┐
                      │ - Timeout    │     │ HTTP 200? ──► Done│
                      │   (30s)      │     │ HTTP 4xx ──► DLQ  │
                      │ - Retry with │     │ HTTP 5xx/timeout  │
                      │   exp backoff│     │   ──► Retry queue │
                      └──────────────┘     └──────────────────┘

Retry schedule: 1m → 5m → 30m → 2h → 12h → 24h (then DLQ)
```

**Webhook contract:**
```json
POST <user_configured_url>
Content-Type: application/json
X-Signature: HMAC-SHA256(payload, user_webhook_secret)
X-Timestamp: 1708862400
X-Idempotency-Key: uuid-v4

{
  "event": "document.processing.completed",
  "document_id": "doc_abc123",
  "status": "completed",
  "result_url": "https://api.platform.com/v1/documents/doc_abc123/results",
  "metadata": {
    "pages_processed": 142,
    "processing_duration_ms": 34500,
    "extraction_summary": { ... }
  },
  "timestamp": "2026-02-25T10:30:00Z"
}
```

**Reliability guarantees:**
- **At-least-once delivery** with idempotency keys for consumer-side deduplication.
- **HMAC-SHA256 signatures** so consumers can verify payloads originate from the platform.
- **Exponential backoff retry** with configurable max attempts.
- **Dead-letter queue** for permanently failed deliveries with dashboard visibility.

---

## 4. Scaling Architecture for 100K Concurrent Users

### 4.1 Compute Scaling

```
┌─────────────────────────────────────────────────────────┐
│                  Kubernetes Cluster                      │
│              (EKS / GKE, multi-AZ)                      │
│                                                         │
│  ┌─────────────────┐  Horizontal Pod Autoscaler (HPA)   │
│  │ API Pods         │  Scale on: CPU, request rate       │
│  │ (10-200 pods)    │  Min: 10 | Max: 200                │
│  └─────────────────┘                                    │
│                                                         │
│  ┌─────────────────┐  HPA + KEDA (queue-based scaling)  │
│  │ Validation Pods  │  Scale on: queue depth             │
│  │ (5-100 pods)     │  Min: 5 | Max: 100                 │
│  └─────────────────┘                                    │
│                                                         │
│  ┌─────────────────┐  HPA + KEDA                        │
│  │ ML Worker Pods   │  Scale on: queue depth             │
│  │ (GPU nodes)      │  Min: 2 | Max: 50                  │
│  │ (Spot instances) │  Node pool: GPU (g5/p4 instances)  │
│  └─────────────────┘                                    │
│                                                         │
│  ┌─────────────────┐  HPA + KEDA                        │
│  │ Extraction Pods  │  Scale on: queue depth             │
│  │ (5-80 pods)      │  Min: 5 | Max: 80                  │
│  └─────────────────┘                                    │
│                                                         │
│  ┌─────────────────┐  HPA                               │
│  │ Webhook Pods     │  Scale on: queue depth             │
│  │ (3-30 pods)      │  Min: 3 | Max: 30                  │
│  └─────────────────┘                                    │
│                                                         │
│  Cluster Autoscaler: Adds/removes nodes automatically   │
└─────────────────────────────────────────────────────────┘
```

### 4.2 Capacity Estimation

| Metric | Value | Rationale |
|---|---|---|
| Peak concurrent users | 100,000 | Given requirement |
| Upload rate (peak) | ~10,000/min | Assume 10% uploading simultaneously |
| Avg document size | 500 MB | Mid-range estimate |
| Storage ingress (peak) | ~80 Gbps | 10K docs × 500MB / 60s (handled by S3 directly) |
| API requests/sec | ~50,000 | Upload initiation, status polling, result retrieval |
| Processing throughput | ~170 docs/sec | 10K docs/min = ~167/sec |

Application servers never handle file bytes (presigned URL pattern), so the API layer only serves lightweight JSON — this is why 100-200 API pods can handle 50K req/s.

### 4.3 Tenant-Aware Resource Quotas and Fair Scheduling

The "noisy neighbor" problem occurs when one large tenant consumes disproportionate processing capacity, starving others. The architecture uses a multi-level fairness system.

```
┌──────────────────────────────────────────────────────────────────┐
│               Tenant Fair Scheduling Architecture                 │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Tier 1: Admission Control (API Gateway)                     │  │
│  │                                                               │  │
│  │  Per-tenant rate limits (Section 3.1.2) prevent any single    │  │
│  │  tenant from flooding the upload endpoint.                    │  │
│  └──────────────────────────┬──────────────────────────────────┘  │
│                              │                                    │
│  ┌──────────────────────────▼──────────────────────────────────┐  │
│  │  Tier 2: Weighted Fair Queuing (Processing Pipeline)         │  │
│  │                                                               │  │
│  │  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  │  │
│  │  │ Priority Queue  │  │ Standard Queue │  │ Bulk Queue     │  │  │
│  │  │ (Enterprise)    │  │ (Pro)          │  │ (Free)         │  │  │
│  │  │ Weight: 50%     │  │ Weight: 35%    │  │ Weight: 15%    │  │  │
│  │  └────────────────┘  └────────────────┘  └────────────────┘  │  │
│  │                                                               │  │
│  │  Workers poll from queues proportional to weights.            │  │
│  │  Within each queue, FIFO ordering ensures individual tenant   │  │
│  │  fairness.                                                    │  │
│  └──────────────────────────┬──────────────────────────────────┘  │
│                              │                                    │
│  ┌──────────────────────────▼──────────────────────────────────┐  │
│  │  Tier 3: Per-Tenant Concurrency Limits                       │  │
│  │                                                               │  │
│  │  Max concurrent documents in pipeline per tenant:             │  │
│  │  - Free: 2 concurrent                                        │  │
│  │  - Pro: 20 concurrent                                        │  │
│  │  - Enterprise: 200 concurrent (configurable)                 │  │
│  │                                                               │  │
│  │  Tracked in Redis: INCR on pipeline entry, DECR on exit.     │  │
│  │  Exceeding limit → document queued but not dispatched to     │  │
│  │  workers until a slot opens.                                  │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Isolation guarantee: Even if an enterprise tenant submits 10K     │
│  documents, free/pro tenants still get their weighted share of     │
│  processing capacity. No tenant can starve others.                 │
└──────────────────────────────────────────────────────────────────┘
```

### 4.4 Cold-Start and Warm-Up Strategy

GPU worker pods and ML model loading have significant cold-start latency that can impact throughput during scale-up events.

| Component | Cold-start time | Mitigation |
|---|---|---|
| API pods | ~5s (container pull + startup) | Pre-pulled images on all nodes (DaemonSet warm cache). Min replicas: 10 (never scales to zero). |
| Validation workers | ~8s | Min replicas: 5. Liveness probe with startup grace period. |
| ML GPU workers | ~45-90s (model loading into GPU memory) | Min replicas: 2 (always warm). Models pre-loaded at startup, not lazily. KEDA scales proactively (trigger at queue depth 5, not 50). |
| Extraction workers | ~5s | Min replicas: 5. Same strategy as API pods. |

**Proactive scaling:** KEDA triggers are configured with low thresholds for GPU workers specifically because cold-start is expensive. Scaling up early when the queue has just 5 messages avoids the scenario where 50 messages pile up while waiting 90 seconds for a new GPU pod.

---

## 5. Security Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Security Layers                             │
│                                                                 │
│  EDGE          │  APPLICATION        │  DATA                    │
│  ─────────     │  ──────────────     │  ────                    │
│  WAF           │  OAuth2 / JWT       │  AES-256 at rest         │
│  DDoS Shield   │  RBAC per tenant    │  TLS 1.3 in transit      │
│  Geo-blocking  │  Input validation   │  Per-tenant encryption   │
│  Rate limiting │  CSRF protection    │  keys (KMS)              │
│  TLS 1.3       │  API key rotation   │  S3 bucket policies      │
│  Bot detection │  Audit logging      │  DB encryption           │
│                │  Virus scanning     │  Backup encryption       │
│                │  (ClamAV on upload) │                          │
│                │  Content-type       │                          │
│                │  validation         │                          │
└─────────────────────────────────────────────────────────────────┘
```

### 5.1 Network Security Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                         VPC (10.0.0.0/16)                            │
│                                                                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  Public Subnets (10.0.1.0/24, 10.0.2.0/24, 10.0.3.0/24)      │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │  │
│  │  │  NAT Gateway │  │  ALB / NLB   │  │  Bastion Host│         │  │
│  │  │  (per AZ)    │  │  (multi-AZ)  │  │  (SSH jump)  │         │  │
│  │  └──────────────┘  └──────────────┘  └──────────────┘         │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  Private Subnets - Application (10.0.10.0/24 - 10.0.12.0/24)  │  │
│  │  ┌──────────┐  ┌──────────────┐  ┌──────────────┐             │  │
│  │  │ API Pods  │  │ Worker Pods  │  │ Webhook Pods │             │  │
│  │  │ (K8s)    │  │ (K8s)        │  │ (K8s)        │             │  │
│  │  └──────────┘  └──────────────┘  └──────────────┘             │  │
│  │  Security Group: Allow inbound from ALB only (ports 8080)      │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  Private Subnets - Data (10.0.20.0/24 - 10.0.22.0/24)         │  │
│  │  ┌──────────┐  ┌──────────────┐  ┌──────────────┐             │  │
│  │  │ PostgreSQL│  │ Redis Cluster│  │ Elasticsearch│             │  │
│  │  │ (RDS)    │  │ (ElastiCache)│  │ (optional)   │             │  │
│  │  └──────────┘  └──────────────┘  └──────────────┘             │  │
│  │  Security Group: Allow inbound from App subnets only (DB ports)│  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  VPC Endpoints (Private Link):                                       │
│  ├── S3 Gateway Endpoint (no internet traversal for S3 access)       │
│  ├── SQS Interface Endpoint                                          │
│  ├── KMS Interface Endpoint                                          │
│  ├── ECR Interface Endpoint                                          │
│  └── CloudWatch Interface Endpoint                                   │
│                                                                      │
│  VPC Flow Logs → CloudWatch / S3 (all traffic logged for audit)      │
└──────────────────────────────────────────────────────────────────────┘
```

**Key principles:**
- **Zero-trust networking**: No service trusts another by default. All inter-service communication is authenticated (mTLS via service mesh such as Istio or Linkerd).
- **No direct internet access** for application or data tier pods. All outbound traffic routes through NAT Gateways.
- **VPC Endpoints** keep traffic to AWS services (S3, SQS, KMS) within the AWS network — never traversing the public internet.
- **Security groups** act as per-instance firewalls with least-privilege rules. Data-tier SGs only accept connections from application-tier SGs on specific ports.
- **Network ACLs** provide a secondary stateless firewall layer at the subnet level.
- **VPC Flow Logs** capture all network traffic metadata for security audit and anomaly detection.

### 5.2 Secrets Management & API Authentication

```
┌─────────────────────────────────────────────────────────────────┐
│                    Secrets Management                           │
│                                                                 │
│  ┌───────────────────┐     ┌──────────────────────────────────┐│
│  │  AWS Secrets       │     │  HashiCorp Vault (alternative)   ││
│  │  Manager / SSM     │     │                                  ││
│  │                    │     │  - Dynamic DB credentials         ││
│  │  - DB credentials  │     │  - PKI / mTLS certificate issue  ││
│  │  - API keys        │     │  - Encryption as a service       ││
│  │  - Webhook signing │     │  - Lease-based secret rotation   ││
│  │    secrets         │     │  - Audit log of all access       ││
│  │  - KMS key refs    │     │                                  ││
│  └───────────────────┘     └──────────────────────────────────┘│
│                                                                 │
│  Rotation Policy:                                               │
│  - DB credentials: Rotated every 30 days (automated)           │
│  - API signing keys: Rotated every 90 days                     │
│  - Webhook secrets: Per-tenant, rotatable on demand             │
│  - TLS certificates: Auto-renewed via cert-manager (Let's      │
│    Encrypt)                                                     │
│                                                                 │
│  Access Policy:                                                 │
│  - Pods access secrets via K8s service account → IAM role       │
│    (IRSA)                                                       │
│  - No secrets in environment variables or config files          │
│  - All secret access is audit-logged                            │
└─────────────────────────────────────────────────────────────────┘
```

**API Authentication Flow:**

```
Client                   API Gateway              Auth Service         Resource
  │                          │                        │                   │
  │  1. POST /auth/token     │                        │                   │
  │  (client_id + secret     │                        │                   │
  │   or OAuth2 code)        │                        │                   │
  │ ────────────────────────►│───────────────────────►│                   │
  │                          │                        │                   │
  │                          │  Validate credentials  │                   │
  │                          │  Issue JWT (RS256):     │                   │
  │                          │  {                      │                   │
  │                          │    sub: "user_123",     │                   │
  │                          │    tenant: "tenant_a",  │                   │
  │                          │    roles: ["uploader"], │                   │
  │                          │    exp: +1h,            │                   │
  │                          │    jti: "unique_id"     │                   │
  │                          │  }                      │                   │
  │  2. {access_token,       │◄───────────────────────│                   │
  │      refresh_token}      │                        │                   │
  │ ◄────────────────────────│                        │                   │
  │                          │                        │                   │
  │  3. GET /documents       │                        │                   │
  │  Authorization: Bearer   │                        │                   │
  │  <JWT>                   │                        │                   │
  │ ────────────────────────►│                        │                   │
  │                          │  Verify JWT signature   │                   │
  │                          │  Check expiry           │                   │
  │                          │  Extract tenant_id      │                   │
  │                          │  Enforce RBAC           │                   │
  │                          │────────────────────────────────────────────►│
  │                          │                        │  Query with       │
  │                          │                        │  tenant_id filter │
  │  4. Response             │◄───────────────────────────────────────────│
  │ ◄────────────────────────│                        │                   │
```

- **JWT tokens** signed with RS256 (asymmetric) so any service can verify without sharing the signing key.
- **Short-lived access tokens** (1 hour) + **refresh tokens** (7 days, stored hashed in DB, single-use with rotation).
- **Token revocation**: Maintain a Redis-backed revocation list (JTI blacklist) checked on every request. List entries auto-expire when the token's `exp` passes.
- **RBAC roles**: `admin`, `uploader`, `viewer` — enforced at the API Gateway before requests reach backend services.

### 5.3 Multi-Tenancy Isolation

```
Tenant A ──► API (JWT with tenant_id claim)
                │
                ├──► S3: bucket/tenant_a/*     (bucket policy enforced)
                ├──► DB: WHERE tenant_id = 'a'  (row-level security)
                ├──► Queue: tagged messages      (filtered consumption)
                └──► Logs: tenant-scoped         (audit trail)
```

- **Logical isolation** by default (shared infrastructure, tenant ID on every record).
- **Physical isolation** option for enterprise tiers (dedicated DB schema, separate S3 prefix with distinct KMS keys).
- **Row-Level Security (RLS)** in PostgreSQL prevents cross-tenant data access even if application code has bugs.

### 5.4 Document Security

See **Appendix C** for the complete document integrity and malicious file protection subsystem — a 5-gate defense-in-depth pipeline (integrity verification → type detection → multi-engine malware scan → sandboxed structural validation → optional content disarm & reconstruction) with quarantine bucket isolation.

- Virus scan (ClamAV) is the **first** processing step before any ML pipeline touches the file.
- Documents stored with **server-side encryption** (SSE-KMS), with optional customer-managed keys (CMK) for enterprise tenants.
- Presigned URLs for download **expire in 15 minutes** and are scoped to the requesting user's tenant.
- All document access is **audit-logged** (who accessed what, when).

---

## 6. Reliability & Availability (99.9%)

### 6.1 SLO/SLI Definitions and Error Budget

Before designing for 99.9%, we must define exactly what we are measuring.

```
┌──────────────────────────────────────────────────────────────────┐
│                  Service Level Objectives (SLOs)                  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  SLO 1: API Availability                                    │  │
│  │  Indicator (SLI): % of non-5xx responses over 5-min window  │  │
│  │  Target: 99.9%                                              │  │
│  │  Measurement: (total_requests - 5xx_responses) / total      │  │
│  │  Error budget: 0.1% = ~43 minutes/month of errors           │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  SLO 2: Upload Success Rate                                 │  │
│  │  Indicator (SLI): % of initiated uploads that complete       │  │
│  │  Target: 99.5% (lower — network failures on 2GB files)      │  │
│  │  Measurement: completed_uploads / initiated_uploads          │  │
│  │  Excludes: Client-cancelled uploads                         │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  SLO 3: Document Processing Latency                         │  │
│  │  Indicator (SLI): p95 time from upload complete → webhook   │  │
│  │  Target: < 5 minutes for documents ≤ 100MB                  │  │
│  │          < 30 minutes for documents ≤ 2GB                   │  │
│  │  Measurement: webhook_timestamp - s3_upload_complete_time   │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  SLO 4: Webhook Delivery Reliability                        │  │
│  │  Indicator (SLI): % of webhooks delivered within 1 minute   │  │
│  │  Target: 99.0% (first attempt)                              │  │
│  │          99.9% (within retry window, 24 hours)              │  │
│  │  Measurement: Tracked per webhook event in the DB           │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Error Budget Policy:                                              │
│  - Budget < 50% remaining → freeze non-critical deployments       │
│  - Budget < 25% remaining → all hands on reliability work          │
│  - Budget exhausted → feature freeze until next window             │
│  - Burn rate alerts: If burning 10x normal rate, page on-call      │
│                                                                    │
│  Dashboard: Real-time SLO dashboard in Grafana showing             │
│  remaining error budget per SLO, burn rate, and trend              │
└──────────────────────────────────────────────────────────────────┘
```

### 6.2 Multi-AZ Deployment

```
                    Region: us-east-1
    ┌──────────────┬──────────────┬──────────────┐
    │    AZ-1a     │    AZ-1b     │    AZ-1c     │
    │              │              │              │
    │ API pods     │ API pods     │ API pods     │
    │ Workers      │ Workers      │ Workers      │
    │ Redis node   │ Redis node   │ Redis node   │
    │ PG primary   │ PG replica   │ PG replica   │
    └──────────────┴──────────────┴──────────────┘
                         │
              ┌──────────▼──────────┐
              │  S3 (11 9s durable, │
              │  99.99% available)  │
              └─────────────────────┘
```

### 6.3 Failure Modes & Mitigations

| Failure | Impact | Mitigation |
|---|---|---|
| Single AZ outage | 33% capacity loss | Auto-failover, traffic rerouted to healthy AZs |
| Database primary failure | Write unavailability | Multi-AZ RDS with automatic failover (<60s) |
| Worker pod crash | In-flight document processing lost | Message remains in queue (visibility timeout), another worker picks it up |
| ML model serving failure | Processing stalls | Circuit breaker pattern, fallback to previous model version |
| Queue service degradation | Pipeline backpressure | Dead-letter queues, backpressure alerts, buffering in S3 events |
| Webhook endpoint down | User not notified | Retry with exponential backoff (up to 24h), DLQ + dashboard |
| Object storage outage | Upload/download fails | S3 SLA is 99.99%; cross-region replication for critical data |

### 6.4 Resilience Patterns

#### Circuit Breaker Configuration

```
┌──────────────────────────────────────────────────────────────┐
│              Circuit Breaker State Machine                     │
│                                                                │
│   ┌──────────┐  failure_rate > 50%   ┌──────────┐             │
│   │  CLOSED  │ ──────────────────── ►│   OPEN   │             │
│   │ (normal) │  (over 10-request     │ (reject  │             │
│   │          │   sliding window)     │  fast)   │             │
│   └────┬─────┘                       └────┬─────┘             │
│        │                                  │                   │
│        │  success                   30s timeout               │
│        │                                  │                   │
│        │              ┌───────────────────▼────┐              │
│        └───────────── │     HALF-OPEN          │              │
│                       │  (allow 3 probe reqs)  │              │
│                       │  2 of 3 succeed → CLOSE│              │
│                       │  else → OPEN again     │              │
│                       └────────────────────────┘              │
│                                                                │
│  Per-Dependency Configuration:                                 │
│  ┌──────────────┬────────────┬────────────┬──────────────┐    │
│  │ Dependency   │ Threshold  │ Window     │ Fallback     │    │
│  ├──────────────┼────────────┼────────────┼──────────────┤    │
│  │ ML Model     │ 50% fail   │ 10 requests│ Previous     │    │
│  │ Inference    │            │            │ model version│    │
│  ├──────────────┼────────────┼────────────┼──────────────┤    │
│  │ Webhook      │ 70% fail   │ 20 requests│ Queue for    │    │
│  │ Delivery     │ (per URL)  │ (per URL)  │ later retry  │    │
│  ├──────────────┼────────────┼────────────┼──────────────┤    │
│  │ Elasticsearch│ 50% fail   │ 10 requests│ Skip indexing│    │
│  │ Indexing     │            │            │ (backfill    │    │
│  │              │            │            │  later)      │    │
│  ├──────────────┼────────────┼────────────┼──────────────┤    │
│  │ Redis Cache  │ 30% fail   │ 20 requests│ Bypass cache,│    │
│  │              │            │            │ hit DB direct│    │
│  └──────────────┴────────────┴────────────┴──────────────┘    │
└──────────────────────────────────────────────────────────────┘
```

**Additional resilience patterns:**
- **Bulkheads**: Separate thread/connection pools per downstream dependency so one failing service doesn't exhaust resources for others.
- **Idempotent processing**: Every pipeline stage can be retried safely. Workers use document version + stage as a deduplication key.
- **Health checks**: Liveness and readiness probes on every pod. Unhealthy pods are automatically replaced.
- **Chaos testing**: Regular game days using tools like Litmus/Chaos Monkey to validate failure handling.

#### Partial Pipeline Failure and Recovery

When a document fails partway through the pipeline (e.g., ML stage succeeds but extraction crashes), the system must not re-process completed stages.

```
Document State Machine:

  PENDING ──► VALIDATING ──► VALIDATED ──► ML_PROCESSING ──► ML_COMPLETED
                 │                              │                  │
                 ▼                              ▼                  ▼
              VALIDATION_FAILED           ML_FAILED          EXTRACTING
                                                                  │
                                                            ┌─────┴─────┐
                                                            ▼           ▼
                                                       COMPLETED    EXTRACTION_FAILED

Recovery rules:
- Temporal/Step Functions records the LAST COMPLETED stage
- On retry, execution resumes from the NEXT stage (not from scratch)
- Each stage is idempotent: re-running a completed stage produces
  the same output (writes are upserts, not inserts)
- Stage outputs are stored in S3 (e.g., s3://bucket/doc_id/stage2_output.json)
  so downstream stages can re-read them without re-running upstream
```

---

## 7. Observability

See **Appendix E** for the dedicated failure and error logging subsystem — structured event schema, failure taxonomy covering all platform error codes, correlation engine, alert routing with causal suppression, tenant-facing error translation, DLQ monitoring, and logging pipeline reliability guarantees.

```
┌──────────────────────────────────────────────────────┐
│                  Observability Stack                  │
│                                                      │
│  ┌────────────┐  ┌────────────┐  ┌────────────────┐  │
│  │  Metrics    │  │  Logging   │  │  Tracing       │  │
│  │ Prometheus  │  │ ELK / Loki │  │ Jaeger / X-Ray │  │
│  │ + Grafana   │  │            │  │                │  │
│  └────────────┘  └────────────┘  └────────────────┘  │
│                                                      │
│  Key Dashboards:                                     │
│  - Upload success rate, latency (p50/p95/p99)        │
│  - Queue depth per stage (leading indicator)         │
│  - Processing throughput (docs/sec)                  │
│  - ML inference latency and error rate               │
│  - Webhook delivery success rate                     │
│  - Per-tenant usage and quota tracking               │
│  - Error budget burn rate (SLO tracking)             │
│                                                      │
│  Alerting:                                           │
│  - PagerDuty/OpsGenie integration                    │
│  - Alert on: error rate > 1%, queue depth growing    │
│    for > 5min, p99 latency breached, pod restarts    │
└──────────────────────────────────────────────────────┘
```

---

## 8. Cost Optimization Strategy

| Strategy | Mechanism | Estimated Savings |
|---|---|---|
| **Spot/Preemptible instances** for ML GPU workers | Workers are fault-tolerant (queue-based), safe for spot | 60-70% on GPU compute |
| **S3 Intelligent Tiering** | Auto-moves cold documents to cheaper storage classes | 40-60% on storage |
| **Reserved instances** for baseline API/DB load | Predictable base capacity on 1-year commitments | 30-40% on baseline compute |
| **Queue-based autoscaling (KEDA)** | Scale to zero during off-peak for non-critical workers | Variable, significant off-peak |
| **Presigned URL uploads** | Zero egress/compute cost for file transfer on app servers | Eliminates transfer servers entirely |
| **Right-sized DB instances** | Read replicas only during peak, scale down at night | 20-30% on database |
| **CDN caching** | Cache API responses where possible (document status, results) | Reduces origin load |

### Monthly Cost Estimate at Scale (100K Concurrent Users, AWS us-east-1)

```
┌──────────────────────────────────────────────────────────────────┐
│                  Monthly Cost Estimate (USD)                      │
│                                                                    │
│  Component                  │ Specs               │ Est. Monthly  │
│  ──────────────────────────┼─────────────────────┼──────────────  │
│  EKS Cluster (control)      │ 2 clusters          │      $146     │
│  API Nodes (m6i.2xlarge)    │ 10-25 nodes RI      │    $5,400     │
│  GPU Nodes (g5.2xlarge)     │ 5-15 nodes spot     │    $8,200     │
│  Worker Nodes (m6i.xlarge)  │ 10-20 nodes mixed   │    $3,600     │
│  RDS PostgreSQL (r6g.4xl)   │ Primary + 3 replica │    $7,800     │
│  ElastiCache Redis          │ 3-node r6g.xlarge   │    $2,100     │
│  S3 Storage                 │ ~500TB w/ tiering   │    $8,500     │
│  S3 Requests                │ ~100M PUT/GET       │    $   550    │
│  Data Transfer              │ ~50TB outbound       │    $4,500     │
│  SQS                        │ ~500M messages       │    $   200    │
│  CloudFront CDN             │ ~100TB served        │    $8,500     │
│  WAF + Shield Advanced      │ Standard rules       │    $3,000     │
│  KMS                        │ ~100 keys + requests │    $   300    │
│  CloudWatch / Monitoring    │ Logs, metrics, traces│    $2,000     │
│  Secrets Manager            │ ~200 secrets         │    $     80   │
│  Misc (NAT GW, ELB, etc)   │                      │    $2,500     │
│  ──────────────────────────┼─────────────────────┼──────────────  │
│  TOTAL (before discounts)   │                      │  ~$57,400     │
│  After RI + Spot savings    │ ~35% avg reduction   │  ~$37,300     │
│                              │                      │               │
│  Cost per user/month         │                      │    ~$0.37     │
│  (at 100K users)             │                      │               │
└──────────────────────────────────────────────────────────────────┘

Cost distribution:
Compute (K8s nodes + GPU)       ██████████████████   ~46%
Storage (S3 + DB + Redis)       ████████████         ~32%
Networking (CDN + transfer)     ██████               ~17%
Managed Services (queues, etc)  ██                   ~ 5%

Notes:
- GPU costs are the largest variable — highly dependent on processing
  volume and model complexity. The estimate assumes 50% spot coverage.
- S3 costs decrease significantly after 90 days due to lifecycle
  policies (Glacier transition).
- At lower utilization (e.g., 10K users), KEDA scale-to-zero
  reduces compute costs by ~60%.
```

---

## 9. Request Flow — End to End

```
 User                    Platform                              Infrastructure
  │                         │                                       │
  │  1. POST /uploads       │                                       │
  │ ───────────────────────►│                                       │
  │                         │  Authenticate (JWT)                   │
  │                         │  Validate request                     │
  │                         │  Check tenant quota + rate limit      │
  │                         │  Check duplicate (SHA-256)            │
  │                         │  Generate presigned URL               │
  │  2. {upload_id,         │                                       │
  │      presigned_url,     │                                       │
  │      part_urls: [...]}  │                                       │
  │ ◄───────────────────────│                                       │
  │                         │                                       │
  │  3. PUT part_url[0..N]  │                                       │
  │ ────────────────────────────────────────────────────────────────►│ S3
  │    (multipart, direct)  │                                       │
  │                         │                                       │
  │  4. POST /uploads/      │                                       │
  │     {id}/complete       │                                       │
  │ ───────────────────────►│  CompleteMultipartUpload → S3         │
  │                         │                                       │
  │  5. {document_id,       │                                       │
  │      status: processing}│                                       │
  │ ◄───────────────────────│                                       │
  │                         │                                       │
  │                         │  6. S3 Event → SQS                    │
  │                         │ ◄─────────────────────────────────────│
  │                         │                                       │
  │                         │  7. Orchestrator picks up event       │
  │                         │     ├─ Stage 1: Validate              │
  │                         │     ├─ Stage 2: ML Processing         │
  │                         │     ├─ Stage 3: Extract & Store       │
  │                         │     └─ Emit completion event          │
  │                         │                                       │
  │  8. (optional) GET      │                                       │
  │     /documents/{id}     │                                       │
  │     /status             │                                       │
  │ ───────────────────────►│  Return current status from cache     │
  │ ◄───────────────────────│                                       │
  │                         │                                       │
  │  9. POST webhook        │                                       │
  │ ◄───────────────────────│  Signed payload with results          │
  │                         │                                       │
  │ 10. GET /documents/     │                                       │
  │     {id}/results        │                                       │
  │ ───────────────────────►│  Return extracted data                │
  │ ◄───────────────────────│                                       │
```

---

## 10. Technology Choices Summary

| Component | Primary Choice | Alternative |
|---|---|---|
| **Container Orchestration** | Kubernetes (EKS/GKE) | ECS Fargate |
| **API Gateway** | Kong / AWS API Gateway | Envoy + custom |
| **Object Storage** | AWS S3 | Google Cloud Storage |
| **Message Queue** | Amazon SQS + SNS | Apache Kafka (if ordering needed) |
| **Workflow Orchestration** | Temporal | AWS Step Functions |
| **Relational Database** | PostgreSQL (RDS Multi-AZ) | Aurora PostgreSQL |
| **Cache** | Redis Cluster (ElastiCache) | Memcached |
| **ML Serving** | SageMaker / Triton Inference Server | KServe on K8s |
| **Monitoring** | Prometheus + Grafana | Datadog |
| **Logging** | ELK Stack / Loki | CloudWatch Logs |
| **Tracing** | Jaeger / AWS X-Ray | OpenTelemetry + Zipkin |
| **CI/CD** | GitHub Actions + ArgoCD | GitLab CI + FluxCD |
| **IaC** | Terraform | Pulumi |

---

## 11. Deployment Strategy

```
┌─────────────────────────────────────────────┐
│          GitOps Deployment Pipeline          │
│                                             │
│  Code Push → CI (lint, test, scan)          │
│     → Container Build                       │
│     → Security Scan (Trivy/Snyk)            │
│     → Push to ECR/GCR                       │
│     → ArgoCD detects change                 │
│     → Canary rollout (5% → 25% → 100%)     │
│     → Automated rollback on error spike     │
└─────────────────────────────────────────────┘
```

- **Canary deployments** for all services — route 5% traffic to new version, monitor error rates, auto-promote or rollback.
- **Blue/green for database migrations** — run migrations as backward-compatible first, deploy new code, then clean up.
- **Feature flags** for gradual rollout of new ML models.

### Database Schema Evolution Strategy

Database migrations are a reliability risk. Large schema changes on tables with millions of rows can lock tables and cause downtime.

```
Migration Safety Rules:

1. All migrations MUST be backward-compatible
   - Add column (nullable or with default): SAFE
   - Drop column: Two-phase (stop writing → deploy → drop in next release)
   - Rename column: Create new → backfill → update code → drop old
   - Add index: CREATE INDEX CONCURRENTLY (non-blocking in PostgreSQL)

2. Migration workflow:
   Code v1 (reads old + new) → Deploy v1 → Run migration →
   Code v2 (reads new only) → Deploy v2 → Clean up old column

3. Large data migrations (>1M rows):
   - Use pg_repack or online schema change tools
   - Backfill in batches (10K rows/batch, with sleep between batches)
   - Monitor replication lag during backfill

4. Rollback:
   - Every migration has a reverse migration
   - Tested in staging before production
   - If migration takes >5 minutes, it must be run as a background job
     (not blocking the deployment pipeline)
```

---

## 12. Key Architectural Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| Presigned URL upload (client → S3 direct) | Eliminates app servers as bottleneck for 2GB files | Slightly more complex client integration |
| Event-driven pipeline (not synchronous) | Decouples stages, enables independent scaling, fault tolerance | Higher latency vs. synchronous (acceptable for large doc processing) |
| Workflow engine for orchestration | Reliable state tracking, built-in retry/timeout | Additional infrastructure component to manage |
| Kubernetes over serverless for workers | Predictable performance for ML workloads, GPU support, cost control | Higher operational complexity vs. Lambda |
| PostgreSQL over NoSQL | ACID guarantees for financial/document metadata, RLS for multi-tenancy | Requires careful sharding strategy at extreme scale |
| At-least-once webhook delivery | Simpler, more reliable than exactly-once | Consumers must handle idempotency |
| Multi-AZ single-region (not multi-region) | Meets 99.9% SLA at lower cost | Does not survive full region outage (would need multi-region for 99.99%) |
| Sliding window rate limiting | Prevents boundary-burst that fixed windows allow | Slightly more Redis memory per tracked window |
| Weighted fair queuing for tenants | Prevents noisy-neighbor while honoring paid tiers | More complex queue infrastructure than single FIFO |
| PgBouncer sidecar (not centralized) | Eliminates SPOF in connection pooling | More pods to manage, slightly higher per-pod memory |

---

## 13. Compliance & Data Governance

### 13.1 Regulatory Framework

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Compliance & Governance                           │
│                                                                      │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────────┐  │
│  │   SOC 2 Type II  │  │   GDPR / CCPA    │  │   ISO 27001         │  │
│  │                  │  │                  │  │                     │  │
│  │ - Access control │  │ - Data residency │  │ - ISMS framework    │  │
│  │ - Audit logging  │  │ - Right to delete│  │ - Risk management   │  │
│  │ - Encryption     │  │ - Data portability│ │ - Incident response │  │
│  │ - Availability   │  │ - Consent mgmt   │  │ - Continuous audit  │  │
│  │ - Change mgmt    │  │ - DPA support    │  │                     │  │
│  └─────────────────┘  └─────────────────┘  └─────────────────────┘  │
│                                                                      │
│  Data Classification:                                                │
│  ┌──────────────┬────────────────────────────────────────────────┐   │
│  │ Level        │ Handling                                       │   │
│  ├──────────────┼────────────────────────────────────────────────┤   │
│  │ Public       │ CDN-cacheable, no encryption requirement       │   │
│  │ Internal     │ Encrypted in transit, access-logged            │   │
│  │ Confidential │ Encrypted at rest + in transit, RLS, audit     │   │
│  │ Restricted   │ Per-tenant KMS keys, field-level encryption,   │   │
│  │              │ privileged access only, full audit trail        │   │
│  └──────────────┴────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

### 13.2 Audit Trail

Every security-relevant action is captured in an immutable audit log:

```json
{
  "event_id": "evt_abc123",
  "timestamp": "2026-02-25T10:30:00Z",
  "actor": { "user_id": "usr_123", "tenant_id": "tnt_456", "ip": "203.0.113.10" },
  "action": "document.upload.initiated",
  "resource": { "type": "document", "id": "doc_789" },
  "result": "success",
  "metadata": { "file_size": 1073741824, "content_type": "application/pdf" }
}
```

- Audit logs are written to an **append-only store** (S3 with Object Lock or an immutable log service).
- Retained for a minimum of **7 years** for SOC 2 compliance.
- Searchable via Elasticsearch for incident investigation.

### 13.3 Data Retention & Deletion

| Data Type | Retention Period | Deletion Method |
|---|---|---|
| Raw uploaded documents | 90 days active, then archived | Lifecycle policy → Glacier → delete after contractual period |
| Extracted/processed data | Retained while tenant is active | Cascade delete on tenant offboarding |
| Audit logs | 7 years minimum | Immutable, auto-expire after retention period |
| User PII | Until deletion request or account closure | Crypto-shredding (destroy tenant KMS key) |
| ML model training data | Duration of model lifecycle | Purged when model is retired |

**GDPR right-to-erasure** is supported via **crypto-shredding**: all tenant data is encrypted with a tenant-specific KMS key. Deleting the key renders all associated data irrecoverable without needing to locate and delete individual records.

---

## 14. Disaster Recovery & Business Continuity

### 14.1 Recovery Objectives

| Metric | Target | Strategy |
|---|---|---|
| **RPO** (Recovery Point Objective) | < 1 hour | Continuous DB replication, S3 cross-region replication |
| **RTO** (Recovery Time Objective) | < 4 hours | Automated infrastructure provisioning via Terraform, pre-built AMIs |
| **MTTR** (Mean Time to Recovery) | < 30 minutes (for non-regional failures) | Auto-healing K8s pods, automated failover |

### 14.2 DR Strategy: Warm Standby

```
┌──────────────────────┐              ┌──────────────────────┐
│   Primary Region      │              │   DR Region           │
│   (us-east-1)         │              │   (us-west-2)         │
│                       │              │                       │
│  ┌─────────────────┐  │   Async      │  ┌─────────────────┐  │
│  │ K8s Cluster     │  │  Replication  │  │ K8s Cluster     │  │
│  │ (full capacity) │  │──────────────►│  │ (reduced, can   │  │
│  └─────────────────┘  │              │  │  scale up)      │  │
│                       │              │  └─────────────────┘  │
│  ┌─────────────────┐  │   Async      │  ┌─────────────────┐  │
│  │ PostgreSQL      │  │  Replication  │  │ PostgreSQL      │  │
│  │ (Primary)       │──────────────────│  │ (Read Replica)  │  │
│  └─────────────────┘  │              │  └─────────────────┘  │
│                       │              │                       │
│  ┌─────────────────┐  │  Cross-Region │  ┌─────────────────┐  │
│  │ S3 Bucket       │  │  Replication  │  │ S3 Bucket       │  │
│  │ (primary)       │──────────────────│  │ (replica)       │  │
│  └─────────────────┘  │              │  └─────────────────┘  │
│                       │              │                       │
│  Route 53 (Active)    │   Failover   │  Route 53 (Standby)  │
└──────────────────────┘   Health Check └──────────────────────┘
```

**Failover procedure:**
1. Route 53 health checks detect primary region failure.
2. DNS failover routes traffic to DR region.
3. DR PostgreSQL replica is promoted to primary (automated).
4. K8s cluster in DR region auto-scales to full capacity.
5. In-flight document processing is recovered from the message queue (messages are replayed from the last checkpoint).

**Regular DR testing:**
- Quarterly failover drills to validate RTO/RPO targets.
- Automated runbooks for failover and failback procedures.
- Post-incident reviews after every drill to improve the process.

---

## 15. CI/CD Security Pipeline

```
┌───────────────────────────────────────────────────────────────────────┐
│                    Secure CI/CD Pipeline                               │
│                                                                       │
│  ┌─────────┐   ┌──────────┐   ┌──────────────┐   ┌───────────────┐  │
│  │ Code     │──►│ Static   │──►│ Build &      │──►│ Integration   │  │
│  │ Commit   │   │ Analysis │   │ Unit Tests   │   │ Tests         │  │
│  └─────────┘   └──────────┘   └──────────────┘   └───────┬───────┘  │
│                                                           │          │
│  ┌─────────────────────────────────────────────────────────▼───────┐  │
│  │                    Security Gate                                │  │
│  │                                                                 │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌────────────────────┐    │  │
│  │  │ SAST         │  │ SCA          │  │ Container Image    │    │  │
│  │  │ (Semgrep /   │  │ (Snyk /      │  │ Scan (Trivy /      │    │  │
│  │  │  CodeQL)     │  │  Dependabot) │  │  Grype)            │    │  │
│  │  │              │  │              │  │                    │    │  │
│  │  │ - SQL inj.   │  │ - Known CVEs │  │ - OS-level vulns   │    │  │
│  │  │ - XSS        │  │ - License    │  │ - Misconfigs       │    │  │
│  │  │ - Secrets in │  │   compliance │  │ - Hardened base    │    │  │
│  │  │   code       │  │ - Outdated   │  │   images (distro-  │    │  │
│  │  │ - Injection  │  │   deps       │  │   less)            │    │  │
│  │  └──────────────┘  └──────────────┘  └────────────────────┘    │  │
│  │                                                                 │  │
│  │  Policy: Block deployment if Critical/High vulnerabilities found│  │
│  └─────────────────────────────────────────────────────────────────┘  │
│                                                           │          │
│  ┌───────────────┐   ┌────────────────┐   ┌──────────────▼────────┐  │
│  │ Staging        │──►│ DAST Scan      │──►│ Production Canary     │  │
│  │ Deployment     │   │ (OWASP ZAP)   │   │ Rollout               │  │
│  │                │   │ against staging│   │ (5% → 25% → 100%)    │  │
│  └───────────────┘   └────────────────┘   └───────────────────────┘  │
│                                                                       │
│  Signed Artifacts:                                                    │
│  - All container images are signed (cosign / Notary)                  │
│  - K8s admission controller rejects unsigned images                   │
│  - SBOM (Software Bill of Materials) generated per build              │
└───────────────────────────────────────────────────────────────────────┘
```

**Supply chain security:**
- **Image signing** with cosign — K8s admission policies reject any unsigned or tampered images.
- **SBOM generation** (SPDX/CycloneDX) for every build, stored alongside the artifact.
- **Dependency pinning** — all dependencies use exact versions, lock files committed.
- **Minimal base images** — distroless or Alpine-based to reduce attack surface.

---

## 16. Summary

This architecture addresses each requirement as follows:

| Requirement | Solution |
|---|---|
| **2 GB document upload** | Presigned URL + S3 multipart upload (client-direct, app servers never handle bytes). Chunked with per-part integrity checks. Resumable on network failure. Duplicate detection via SHA-256. |
| **Document validation** | Pipeline Stage 1: format check, virus scan (ClamAV), schema validation, size enforcement. Poison messages routed to DLQ after 3 retries. |
| **ML pipeline processing** | Pipeline Stage 2: OCR, NLP, NER, classification via GPU workers orchestrated by Temporal/Step Functions. Partial failure recovery resumes from last completed stage. |
| **Save extracted info** | Pipeline Stage 3: structured data → PostgreSQL (with RLS), raw outputs → S3, search index → Elasticsearch. Read replicas for query scaling. |
| **Webhook notification** | HMAC-signed, at-least-once delivery with exponential backoff retry (1m→24h) and dead-letter queue. Idempotency keys for consumer deduplication. |
| **100K concurrent users** | Kubernetes HPA + KEDA queue-based autoscaling. Presigned URL pattern eliminates upload bottleneck. Redis caching, PgBouncer connection pooling, read replicas. Tiered rate limiting and weighted fair queuing prevent noisy-neighbor. |
| **99.9% availability** | Multi-AZ deployment, automated failover, circuit breakers with per-dependency config, warm standby DR. SLO/SLI framework with error budgets. Chaos testing. |
| **High security** | Zero-trust networking (mTLS, private subnets, VPC endpoints), encryption at rest/in transit, RLS multi-tenancy, JWT+RBAC auth, secrets rotation, SOC 2/GDPR compliance, signed CI/CD artifacts, virus scanning, presigned URL expiry. |
| **Cost efficiency** | Spot instances for GPU (60-70% savings), S3 lifecycle tiering, reserved instances for baseline, KEDA scale-to-zero. Estimated ~$37K/month at full scale (~$0.37/user/month). |

---

## 17. Testing Strategy for Distributed Asynchronous Architecture

Traditional testing approaches (unit → integration → E2E) are necessary but insufficient for this architecture. The event-driven pipeline, 2GB file uploads, 100K concurrent users, multi-stage async processing, and at-least-once webhook delivery introduce failure modes that only manifest under concurrency, partial failure, and temporal ordering conditions. This section defines a testing strategy purpose-built for these characteristics.

### 17.1 Testing Pyramid Adapted for Async Event-Driven Systems

```
                          ┌─────────────────────┐
                          │  Production          │
                          │  Observability Tests │  ← Continuous (canary, SLO)
                          │  (Section 17.8)      │
                        ┌─┴─────────────────────┴─┐
                        │   Chaos & Resilience     │  ← Weekly / Pre-release
                        │   Tests (Section 17.7)   │
                      ┌─┴─────────────────────────┴─┐
                      │   Load & Capacity Tests      │  ← Per-release / Nightly
                      │   (Section 17.6)             │
                    ┌─┴─────────────────────────────┴─┐
                    │   End-to-End Pipeline Tests      │  ← Per-PR (staging env)
                    │   (Section 17.5)                 │
                  ┌─┴─────────────────────────────────┴─┐
                  │   Contract & Async Integration Tests │  ← Per-PR (CI)
                  │   (Section 17.4)                     │
                ┌─┴─────────────────────────────────────┴─┐
                │   Component Tests (per-service)          │  ← Per-commit (CI)
                │   (Section 17.3)                         │
              ┌─┴─────────────────────────────────────────┴─┐
              │   Unit Tests (pure logic, no I/O)            │  ← Per-commit (CI)
              │   (Section 17.2)                             │
              └─────────────────────────────────────────────┘
```

**Why the standard pyramid is not enough:** In a synchronous monolith, an E2E test exercises the full request path. In this architecture, a single document upload triggers: presigned URL generation → S3 multipart upload → S3 event notification → SQS message → Temporal workflow → 3 sequential worker stages → PostgreSQL write → Kafka event → webhook fan-out → HTTP delivery with retry. Each boundary is an async handoff where messages can be delayed, duplicated, reordered, or lost. The testing strategy must explicitly target these boundaries.

### 17.2 Unit Tests

**Scope:** Pure business logic with no infrastructure dependencies. All I/O is mocked.

| Component | What to Unit Test | What NOT to Unit Test |
|---|---|---|
| Upload API | Presigned URL parameter construction, size/type validation rules, SHA-256 dedup logic, rate-limit token bucket math | Actual S3 API calls, HTTP request handling |
| Validation workers | Format detection heuristics, schema validation rules, size enforcement logic | ClamAV integration, SQS message parsing |
| ML Pipeline | Pre/post-processing transforms, confidence threshold logic, result aggregation, page chunking math | GPU inference, model loading, Triton gRPC calls |
| Extraction workers | Structured data parsing, field mapping, data normalization | Database writes, S3 reads |
| Webhook service | HMAC signature computation, retry delay calculation (exponential backoff), payload serialization, lane classification logic | HTTP delivery, Kafka consumption, Redis state |
| Orchestrator | Workflow state transition logic, stage routing conditions (e.g., validation failure skips ML) | Temporal/Step Functions SDK interactions |

**Coverage target:** ≥ 90% line coverage for business logic modules. Coverage is not meaningful for thin I/O wrappers — those are tested at the component level.

**Key property-based tests (using Hypothesis / fast-check):**

```
Property: For any valid document metadata, the presigned URL parameters
          always include: content-type restriction, max-size = tenant limit,
          expiry ≤ 6 hours, and a unique upload path.

Property: For any sequence of retry attempts, the backoff delay follows
          min(base * 2^attempt + jitter, max_delay) and never exceeds 24h.

Property: HMAC signature verification round-trips — sign(payload, secret)
          then verify(payload, signature, secret) always succeeds. Any
          single-byte mutation of payload or signature causes rejection.

Property: For any document with N pages, the chunking algorithm produces
          ceil(N / chunk_size) chunks where every page appears in exactly
          one chunk and no chunk exceeds memory_limit bytes.
```

### 17.3 Component Tests (Per-Service, Isolated)

**Scope:** Each microservice tested in isolation with real infrastructure dependencies replaced by lightweight local substitutes (LocalStack for AWS, testcontainers for PostgreSQL/Redis/Kafka). The service under test runs its actual code — only external services are substituted.

```
┌──────────────────────────────────────────────────────────────────┐
│                    Component Test Environment                      │
│                                                                    │
│  ┌─────────────────┐     ┌──────────────────────────────────┐     │
│  │  Service Under   │     │  Testcontainers / LocalStack     │     │
│  │  Test (real code) │────►│                                  │     │
│  │                   │     │  ┌───────────┐ ┌──────────────┐ │     │
│  │  e.g., Upload API │     │  │ LocalStack│ │ PostgreSQL   │ │     │
│  │                   │     │  │ (S3, SQS) │ │ (testcontainer)│     │
│  │                   │     │  └───────────┘ └──────────────┘ │     │
│  │                   │     │  ┌───────────┐ ┌──────────────┐ │     │
│  │                   │     │  │ Redis     │ │ Kafka        │ │     │
│  │                   │     │  │ (testcont.)│ │ (testcont.)  │ │     │
│  └─────────────────┘     │  └───────────┘ └──────────────┘ │     │
│                           └──────────────────────────────────┘     │
│                                                                    │
│  Test harness provides:                                            │
│  - Pre-seeded test data (tenant configs, webhook subscriptions)    │
│  - Queue/topic inspection (read messages produced by the service)  │
│  - Time manipulation (advance clocks for timeout/expiry tests)     │
│  - Failure injection (force S3 503, Redis timeout, PG connection   │
│    refused) to verify per-service resilience                       │
└──────────────────────────────────────────────────────────────────┘
```

**Per-service component test cases:**

#### 17.3.1 Upload Service

| Test Case | Verification |
|---|---|
| Presigned URL generation happy path | S3 CreateMultipartUpload called with correct bucket, key prefix, content-type, and expiry. URL returned to client is well-formed. |
| Upload completion with valid parts | CompleteMultipartUpload called with correct ETags. Document record created in PostgreSQL with status `PENDING`. SQS message enqueued with `document_id`. |
| Upload completion with missing parts | Returns 400 with list of missing part numbers. No DB record or SQS message created. |
| Duplicate detection (same SHA-256) | Returns existing `document_id` without creating new upload. No S3 or SQS interaction. |
| SHA-256 mismatch on completion | Document marked `INVALID` in DB. No SQS message. Client receives 422 with integrity error. |
| Presigned URL expiry enforcement | URL generated with correct `X-Amz-Expires`. Simulated upload after expiry returns 403 from LocalStack S3. |
| Rate limit enforcement | Exceeding tenant tier limit (Redis token bucket) returns 429 with `Retry-After` header. |
| Back-pressure throttling | When SQS queue depth exceeds 50K (simulated), upload API returns 429 instead of generating presigned URL. |
| S3 failure during CreateMultipartUpload | Circuit breaker opens after threshold. Subsequent requests fail fast with 503. Breaker closes after recovery. |

#### 17.3.2 Validation Workers

| Test Case | Verification |
|---|---|
| Valid document | Status transitions: `PENDING → VALIDATING → VALIDATED`. SQS message produced for ML stage. |
| Virus detected (ClamAV) | Status set to `VALIDATION_FAILED`. Webhook event enqueued with failure reason. No ML stage message. |
| Unsupported format | Rejected with specific error code. Document status `VALIDATION_FAILED`. |
| Document exceeds tenant size limit | Rejected even though S3 upload succeeded (defense in depth). |
| Worker crash during processing | Message returns to queue after visibility timeout. Picked up by another worker on retry. |
| Poison message (3 consecutive failures) | Message routed to DLQ. Document marked `FAILED`. Alert metric emitted. |

#### 17.3.3 ML Pipeline Workers

| Test Case | Verification |
|---|---|
| Successful inference | Page-level results stored in S3. Completion tracked in Redis. Aggregated result forwarded to extraction stage. |
| Partial page failure | Failed pages retried individually. Remaining pages not reprocessed (checkpoint recovery). |
| GPU OOM on large page | Worker catches OOM, marks page as failed, continues with remaining pages. |
| Model version canary | When canary flag is set, traffic routes to new model version. Results include model version tag for comparison. |
| Inference timeout | Page-level timeout triggers retry. After 3 retries, page marked failed with fallback result. |

#### 17.3.4 Webhook Dispatcher

| Test Case | Verification |
|---|---|
| Successful first-attempt delivery | HTTP POST to endpoint with correct HMAC signature, payload, and headers. Delivery logged as `delivered`. |
| Endpoint returns 500 | Retry scheduled with correct exponential backoff delay. Delivery logged as `retrying`. |
| Endpoint returns 410 (Gone) | Subscription auto-disabled. No further retries. |
| Slow endpoint (>10s response) | Consumer moved to slow lane. Other tenants unaffected. |
| HMAC signature verification | Signature computed correctly for payload+secret. Rotated secrets produce valid signatures during rotation window. |
| Circuit breaker opens | After threshold failures for an endpoint, requests fail fast. Probe requests sent after cooldown. |
| Retry exhaustion (24h) | After all retries exhausted, delivery moved to DLQ. Tenant notified via dashboard. |

### 17.4 Contract & Async Integration Tests

These tests verify the agreements between services without deploying the full pipeline. They ensure that producers and consumers agree on message schemas, API contracts, and event semantics.

#### 17.4.1 Schema Contract Tests (Pact / AsyncAPI)

```
┌──────────────────────────────────────────────────────────────────┐
│              Contract Testing Architecture                         │
│                                                                    │
│  Producer Side (CI)                Consumer Side (CI)              │
│  ─────────────────                ───────────────────              │
│                                                                    │
│  Upload Service                   Validation Worker                │
│  publishes contract:              verifies contract:               │
│  ┌────────────────────┐          ┌────────────────────┐           │
│  │ {                   │          │ Can I deserialize   │           │
│  │   "document_id": str│  ──────► │ this schema?        │           │
│  │   "tenant_id": str  │  Broker  │ Are required fields │           │
│  │   "s3_key": str     │          │ present?            │           │
│  │   "size_bytes": int │          │ Are types correct?  │           │
│  │   "sha256": str     │          │                     │           │
│  │   "uploaded_at": ts │          └────────────────────┘           │
│  │ }                   │                                           │
│  └────────────────────┘                                           │
│                                                                    │
│  Contracts versioned in Pact Broker or Git-tracked AsyncAPI specs  │
│  CI blocks deployment if consumer cannot parse producer's output   │
│                                                                    │
│  Covered boundaries:                                               │
│  1. Upload API → SQS → Validation Worker (document.uploaded event) │
│  2. Validation Worker → SQS → ML Workers (document.validated event)│
│  3. ML Workers → SQS → Extraction Workers (document.ml_complete)  │
│  4. Extraction Workers → Kafka → Webhook Dispatcher (doc.completed)│
│  5. Webhook Dispatcher → HTTP → Customer Endpoint (webhook payload)│
│  6. All services → PostgreSQL (shared schema migrations)           │
│  7. Upload API → Client SDK (REST API contract, OpenAPI spec)      │
└──────────────────────────────────────────────────────────────────┘
```

**Critical contract properties tested:**

| Boundary | Contract Property | Test |
|---|---|---|
| Upload → SQS | Message schema backward compatibility | Add optional field to message — consumer still parses successfully. Remove required field — CI fails. |
| SQS → Workers | Idempotency key presence | Every message contains `document_id` + `stage` as dedup key. Consumer test verifies processing same message twice produces identical output. |
| Kafka → Webhook | Event ordering guarantee | Events for same `document_id` arrive in causal order. Consumer test replays out-of-order events and verifies correct reordering or rejection. |
| REST API → Client SDK | OpenAPI spec validity | Auto-generated client from OpenAPI spec successfully calls every endpoint in contract tests. Breaking change detection via `openapi-diff`. |
| Webhook → Customer | Payload schema stability | Webhook payload matches published JSON Schema. New fields are additive only. Removed fields trigger deprecation warning in CI. |

#### 17.4.2 Async Handoff Integration Tests

These tests verify that the async boundaries actually work — messages flow from producer to consumer through real (local) queues.

```
Test: Upload-to-Validation Handoff
─────────────────────────────────
Setup: LocalStack SQS + PostgreSQL testcontainer
Steps:
  1. Upload Service writes document record to DB and enqueues SQS message
  2. Test harness polls SQS queue (max 10s timeout)
  3. Validation Worker receives message and begins processing
  4. Assert: Document status transitions from PENDING → VALIDATING
  5. Assert: Message attributes (tenant_id, priority) match document record
  6. Assert: Message deduplication ID matches document_id

Test: Pipeline Completion to Webhook Dispatch
─────────────────────────────────────────────
Setup: Kafka testcontainer + Redis testcontainer + mock HTTP server
Steps:
  1. Extraction Worker publishes document.completed event to Kafka
  2. Webhook Dispatcher consumes event within 5s
  3. Dispatcher looks up subscriptions in Redis, fans out to matching endpoints
  4. Mock HTTP server receives POST with correct HMAC signature
  5. Assert: Delivery logged in DB with status "delivered"
  6. Assert: Event ordering preserved for same document_id

Test: Dead-Letter Queue Flow
────────────────────────────
Setup: LocalStack SQS (main + DLQ)
Steps:
  1. Enqueue message that causes worker to throw unrecoverable error
  2. Worker fails 3 times (ApproximateReceiveCount increments)
  3. Assert: Message appears in DLQ
  4. Assert: Document status set to FAILED in DB
  5. Assert: Failure webhook event emitted
```

### 17.5 End-to-End Pipeline Tests

**Scope:** Full document lifecycle from upload initiation to webhook delivery, running against a shared staging environment that mirrors production infrastructure (real S3, real SQS/Kafka, real PostgreSQL, real Temporal, real Kubernetes workers).

```
┌──────────────────────────────────────────────────────────────────┐
│              E2E Test Environment (Staging)                        │
│                                                                    │
│  Test Runner (CI/CD pipeline)                                      │
│       │                                                            │
│       ├── 1. POST /uploads (create multipart upload)               │
│       │       → Assert: presigned URLs returned                    │
│       │                                                            │
│       ├── 2. PUT parts directly to S3 (using presigned URLs)       │
│       │       → Upload test document (multiple sizes)              │
│       │                                                            │
│       ├── 3. POST /uploads/{id}/complete                           │
│       │       → Assert: status = "processing"                      │
│       │                                                            │
│       ├── 4. Poll GET /documents/{id}/status                       │
│       │       → Assert: transitions through expected states         │
│       │       → PENDING → VALIDATING → VALIDATED → ML_PROCESSING   │
│       │         → ML_COMPLETED → EXTRACTING → COMPLETED            │
│       │       → Timeout: 10 minutes for small docs, 45min for 2GB  │
│       │                                                            │
│       ├── 5. Verify webhook received by test endpoint              │
│       │       → Mock endpoint registered before test               │
│       │       → Assert: HMAC signature valid                       │
│       │       → Assert: payload contains document_id, status,      │
│       │         result_url                                         │
│       │                                                            │
│       ├── 6. GET /documents/{id}/results                           │
│       │       → Assert: extracted data matches expected output      │
│       │         for known test documents                           │
│       │                                                            │
│       └── 7. Verify observability                                  │
│               → Assert: distributed trace spans entire pipeline    │
│               → Assert: metrics emitted for each stage             │
│               → Assert: document appears in audit log              │
└──────────────────────────────────────────────────────────────────┘
```

**E2E test document corpus:**

| Document | Size | Type | Purpose |
|---|---|---|---|
| `small_invoice.pdf` | 500 KB | PDF | Happy path, fast execution, regression baseline |
| `multi_page_contract.pdf` | 50 MB | PDF | Multi-page chunking, NER extraction across pages |
| `scanned_receipt.tiff` | 200 MB | Image | OCR pipeline path, image preprocessing |
| `large_archive.pdf` | 2 GB | PDF | Maximum size limit, multipart upload (20 parts), chunked ML processing, memory pressure |
| `corrupted_header.pdf` | 1 MB | Invalid | Validation failure path, error webhook delivery |
| `eicar_test.txt` | 68 B | Virus test | ClamAV detection, immediate rejection path |
| `empty_document.pdf` | 10 KB | PDF | Edge case: no extractable content |
| `unicode_heavy.pdf` | 5 MB | PDF | UTF-8 handling in extraction, special character preservation |
| `duplicate_of_small.pdf` | 500 KB | PDF | Same SHA-256 as `small_invoice.pdf` — dedup detection |

**E2E tests run on every PR merge to main.** The 2GB test runs nightly only (due to execution time and cost).

### 17.6 Load & Performance Tests

#### 17.6.1 Load Test Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                  Load Test Infrastructure                          │
│                                                                    │
│  ┌──────────────────────────────────────────────────────────┐     │
│  │  Load Generator Cluster (k6 / Locust / Gatling)          │     │
│  │                                                           │     │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐    │     │
│  │  │ Worker 1 │ │ Worker 2 │ │ Worker 3 │ │ Worker N │    │     │
│  │  │ (20K VU) │ │ (20K VU) │ │ (20K VU) │ │ (20K VU) │    │     │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘    │     │
│  │                                                           │     │
│  │  Total: 100K concurrent virtual users                     │     │
│  │  Ramp: 0 → 25K (5min) → 50K (5min) → 100K (5min)        │     │
│  │  Steady state: 100K for 30 minutes                        │     │
│  │  Cool-down: 100K → 0 (5min)                               │     │
│  └──────────────────────────────────────────────────────────┘     │
│                              │                                     │
│                    ┌─────────▼──────────┐                          │
│                    │  Target: Staging    │                          │
│                    │  (production-scale  │                          │
│                    │   infrastructure)   │                          │
│                    └────────────────────┘                          │
│                                                                    │
│  Metrics Collection:                                               │
│  ├── k6 Cloud / Grafana dashboards (real-time)                     │
│  ├── Prometheus (infrastructure metrics)                           │
│  ├── Application logs (error rate, latency distributions)          │
│  └── AWS CloudWatch (S3, SQS, RDS metrics)                        │
└──────────────────────────────────────────────────────────────────┘
```

#### 17.6.2 Load Test Scenarios

| Scenario | Virtual Users | Upload Mix | Duration | Pass Criteria |
|---|---|---|---|---|
| **Baseline** | 10K | 100% small (500KB) | 15 min | p95 API < 200ms, 0% errors |
| **Target concurrency** | 100K | 70% small, 20% medium (50MB), 10% large (500MB) | 30 min | p95 API < 500ms, error rate < 0.1%, queue depth stabilizes |
| **Burst** | 0 → 100K in 60s | 100% small | 10 min | No 503s after initial burst. Autoscaler activates within 90s. Queue depth peaks then drains. |
| **Sustained heavy** | 100K | 50% medium, 50% large (500MB) | 60 min | No memory leaks (RSS stable ±10%). No connection pool exhaustion. DB replication lag < 5s. |
| **Upload-heavy spike** | 100K | 100% large (2GB) | 30 min | S3 multipart uploads complete. No presigned URL generation failures. Pipeline queue depth stays below overflow threshold (50K). |
| **Noisy neighbor** | 100K (1 tenant: 50K, rest: 50K) | 90% large for noisy tenant | 30 min | Other tenants maintain p95 < 500ms. Weighted fair queuing distributes processing capacity per tier weights (50/35/15). |
| **Soak** | 50K | Realistic mix | 8 hours | No memory leaks, no connection leaks, no gradual latency increase. Error budget burn rate stays below 1x. |

#### 17.6.3 Performance SLO Validation

Each load test automatically validates against the SLOs defined in Section 6.1:

```
Automated Pass/Fail Gates:
─────────────────────────
SLO 1 — API Availability:
  Assert: (total_requests - 5xx_responses) / total_requests ≥ 99.9%
  Measurement window: Full test duration

SLO 2 — Upload Success Rate:
  Assert: completed_uploads / initiated_uploads ≥ 99.5%
  Exclude: Client-side timeouts in load generator (network, not platform)

SLO 3 — Processing Latency:
  Assert: p95(upload_complete → webhook_sent) < 5 min (docs ≤ 100MB)
  Assert: p95(upload_complete → webhook_sent) < 30 min (docs ≤ 2GB)

SLO 4 — Webhook Delivery:
  Assert: first_attempt_success_rate ≥ 99.0%
  (Test endpoint is a fast mock — this validates platform, not consumer)

Infrastructure Thresholds:
  - PostgreSQL connection pool utilization < 80%
  - PostgreSQL replication lag < 5 seconds
  - Redis memory usage < 75% of max
  - SQS queue depth returns to baseline within 10 min after test
  - Kubernetes pod restart count = 0 during test
  - GPU memory utilization < 90% (no OOM kills)
  - Node autoscaler provisions new nodes within 120s of demand
```

#### 17.6.4 Database-Specific Load Tests

```
┌──────────────────────────────────────────────────────────────────┐
│              Database Performance Test Suite                       │
│                                                                    │
│  Test: Connection Pool Saturation                                  │
│  ─────────────────────────────                                     │
│  - 200 concurrent connections per PgBouncer pool × N API pods      │
│  - Verify: No "connection refused" errors                          │
│  - Verify: Query latency stays < 50ms p99 under full pool usage   │
│  - Verify: PgBouncer transaction-mode correctly reuses connections │
│                                                                    │
│  Test: Read Replica Lag Under Write Load                           │
│  ───────────────────────────────────────                           │
│  - 10K writes/sec (document status updates) to primary             │
│  - Concurrent 40K reads/sec from replicas                          │
│  - Verify: Replication lag stays < 5s                              │
│  - Verify: Strong-consistency reads (upload status) go to primary  │
│  - Verify: Stale reads from replica are acceptable for             │
│    non-critical queries (document listing, search results)         │
│                                                                    │
│  Test: Tenant Isolation Under Row-Level Security                   │
│  ────────────────────────────────────────────────                  │
│  - 1000 tenants, 100 concurrent queries per tenant                 │
│  - Verify: RLS does not add > 5% query latency overhead            │
│  - Verify: Zero cross-tenant data leakage (query result audit)     │
│                                                                    │
│  Test: Migration Safety                                            │
│  ───────────────────────                                           │
│  - Run CREATE INDEX CONCURRENTLY during peak write load             │
│  - Verify: No table locks, no query timeouts, no replication lag   │
│    spike                                                           │
│  - Run column addition (nullable) during peak load                  │
│  - Verify: Zero downtime, no application errors                    │
└──────────────────────────────────────────────────────────────────┘
```

### 17.7 Chaos & Resilience Tests

Testing failure modes documented in Section 6.3 requires deliberately injecting failures into a running system. This section defines the chaos engineering program that validates every mitigation claim in the architecture.

#### 17.7.1 Chaos Test Framework

```
┌──────────────────────────────────────────────────────────────────┐
│              Chaos Engineering Setup                                │
│                                                                    │
│  Tool: Litmus Chaos / Chaos Mesh (Kubernetes-native)               │
│  Environment: Dedicated chaos staging cluster (not shared staging)  │
│  Baseline: Steady-state load of 20K concurrent users               │
│  Observability: All Grafana dashboards monitored during experiments │
│                                                                    │
│  Experiment Lifecycle:                                              │
│  ┌───────────┐   ┌──────────────┐   ┌─────────────┐               │
│  │ Define     │──►│ Run with     │──►│ Verify      │               │
│  │ Steady     │   │ Fault        │   │ Steady State│               │
│  │ State      │   │ Injection    │   │ Maintained  │               │
│  │ Hypothesis │   │              │   │ (or learn)  │               │
│  └───────────┘   └──────────────┘   └─────────────┘               │
│                                                                    │
│  Safety controls:                                                  │
│  - Automated abort if error rate > 5% (blast radius limit)         │
│  - Run only during business hours with on-call engineer present    │
│  - Each experiment has a documented rollback procedure              │
│  - Experiments are code-reviewed and version-controlled             │
└──────────────────────────────────────────────────────────────────┘
```

#### 17.7.2 Chaos Experiment Catalog

| ID | Experiment | Injection Method | Steady-State Hypothesis | Validates |
|---|---|---|---|---|
| CH-01 | **Kill random worker pods** | `pod-kill` (3 of 10 validation pods) | Documents in flight are re-processed by surviving pods. No data loss. Queue messages re-appear after visibility timeout. | Section 6.3: Worker pod crash mitigation |
| CH-02 | **AZ failure simulation** | Block network to one AZ (security group rule) | Traffic reroutes to remaining 2 AZs. API error rate stays < 0.1%. Processing throughput drops ~33% but recovers as autoscaler compensates. | Section 6.2: Multi-AZ deployment |
| CH-03 | **PostgreSQL primary failover** | Kill RDS primary instance | Automated failover completes in < 60s. Write operations fail then recover. No data corruption. Application reconnects via PgBouncer. | Section 6.3: Database primary failure |
| CH-04 | **Redis cluster node failure** | Kill one Redis node | Cluster redistributes slots. Cache miss rate spikes temporarily. Application falls back to DB for cache misses. No user-visible errors. | Section 6.4: Redis circuit breaker |
| CH-05 | **SQS message delay injection** | Add 30s artificial delay to queue visibility | Processing latency increases but no messages lost. Pipeline completes. SLO 3 (latency) may be violated — verify alerting fires. | Section 3.3.1: Back-pressure handling |
| CH-06 | **GPU worker OOM** | Deploy model variant that exhausts GPU memory | Worker pod killed by OOM killer. Kubernetes restarts pod. Message returns to queue. Inference request retried on healthy pod. | Section B.7.1: GPU worker failure recovery |
| CH-07 | **Webhook endpoint blackhole** | Mock endpoint that accepts connection but never responds | Webhook dispatcher times out. Delivery retried with backoff. Slow consumer moved to slow lane. Other tenants' webhook delivery unaffected. | Section A.6: Slow consumer isolation |
| CH-08 | **Network partition: workers ↔ S3** | iptables rule blocking S3 VPC endpoint | Workers cannot fetch documents. Circuit breaker opens. Pending messages accumulate. After partition heals, processing resumes from queue. | Section 6.4: Circuit breaker |
| CH-09 | **Kafka broker failure** | Kill 1 of 3 Kafka brokers | ISR (in-sync replicas) drops but topic remains available (replication factor 3, min ISR 2). Webhook events continue to flow. | Section A.4: Event log durability |
| CH-10 | **DNS resolution failure** | Corrupt DNS for webhook destination domains | Webhook delivery fails. Retry scheduler activates. After DNS recovery, queued deliveries resume. No event loss. | Section A.7: Delivery engine resilience |
| CH-11 | **Temporal server restart** | Kill Temporal frontend + history services | In-flight workflows pause. After Temporal recovers, workflows resume from last checkpoint. No stage re-execution for completed stages. | Section 3.3: Workflow engine resilience |
| CH-12 | **Spot instance termination** | Simulate AWS 2-minute spot termination notice for GPU nodes | Worker receives SIGTERM, drains current inference batch, checkpoints progress. Karpenter provisions replacement on-demand node. Queue messages re-assigned. | Section B.8.3: Spot instance handling |

#### 17.7.3 Resilience Pattern Verification

```
Circuit Breaker Verification Tests:
────────────────────────────────────
For each dependency in Section 6.4's circuit breaker table:

  Test: {Dependency} circuit breaker OPEN transition
    1. Inject failures exceeding threshold (e.g., 50% of 10 requests for ML inference)
    2. Assert: Circuit transitions to OPEN state
    3. Assert: Subsequent requests fail fast (< 5ms, no downstream call)
    4. Assert: Fallback activates (e.g., previous model version)
    5. Assert: OPEN state logged, metric emitted, alert triggered

  Test: {Dependency} circuit breaker HALF-OPEN recovery
    1. After 30s timeout, circuit enters HALF-OPEN
    2. Allow 3 probe requests through
    3. If 2/3 succeed → Assert: Circuit returns to CLOSED
    4. If < 2/3 succeed → Assert: Circuit returns to OPEN

Idempotency Verification Tests:
────────────────────────────────
For each pipeline stage:

  Test: Duplicate message processing
    1. Send identical message to worker twice (same document_id + stage)
    2. Assert: Stage output is identical both times (upsert, not insert)
    3. Assert: No duplicate records in PostgreSQL
    4. Assert: No duplicate webhook events emitted
    5. Assert: Processing metrics count it once (dedup counter incremented)

Bulkhead Verification Tests:
────────────────────────────
  Test: One dependency exhaustion doesn't affect others
    1. Exhaust all connections in the Elasticsearch connection pool
    2. Assert: S3 operations continue at normal latency
    3. Assert: PostgreSQL queries continue at normal latency
    4. Assert: Only Elasticsearch-dependent features degrade
```

### 17.8 Production Observability Tests (Continuous Verification)

These are not traditional tests — they are continuous assertions running in production that verify system behavior in real time.

```
┌──────────────────────────────────────────────────────────────────┐
│            Production Verification Layer                           │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Synthetic Canary Tests (runs every 5 minutes)              │  │
│  │                                                              │  │
│  │  1. Upload a small test document (canary-tenant)             │  │
│  │  2. Wait for processing completion (timeout: 5 min)          │  │
│  │  3. Verify webhook received by canary endpoint               │  │
│  │  4. Verify extracted data matches expected output             │  │
│  │  5. If any step fails → P1 alert (pipeline broken)           │  │
│  │                                                              │  │
│  │  This exercises the ENTIRE pipeline end-to-end in production │  │
│  │  and catches failures that only appear with real infra.      │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  SLO Burn Rate Alerts (continuous)                           │  │
│  │                                                              │  │
│  │  For each SLO (Section 6.1):                                 │  │
│  │  - 5-minute burn rate > 10x → Page on-call (P1)             │  │
│  │  - 1-hour burn rate > 5x → Alert (P2)                       │  │
│  │  - 24-hour burn rate > 2x → Ticket (P3)                     │  │
│  │                                                              │  │
│  │  This catches gradual degradation that individual errors     │  │
│  │  don't surface.                                              │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Data Integrity Audits (hourly batch)                        │  │
│  │                                                              │  │
│  │  1. Count documents in PROCESSING state > 1 hour             │  │
│  │     → Alert if > threshold (stuck documents)                 │  │
│  │  2. Compare SQS in-flight count vs DB PROCESSING count       │  │
│  │     → Alert on mismatch (message lost or DB inconsistency)   │  │
│  │  3. Verify webhook delivery log completeness:                │  │
│  │     every COMPLETED document has a delivery attempt           │  │
│  │  4. Cross-check S3 objects vs DB document records             │  │
│  │     → Orphaned S3 objects indicate cleanup failure            │  │
│  │  5. Tenant data isolation spot-check: random query sample     │  │
│  │     verified against RLS policy                               │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Deployment Verification (per canary rollout)                │  │
│  │                                                              │  │
│  │  During canary phase (5% → 25% → 100%):                     │  │
│  │  - Compare canary error rate vs baseline (< 1.1x baseline)   │  │
│  │  - Compare canary latency p95 vs baseline (< 1.2x baseline)  │  │
│  │  - Compare canary pod restart count (must be 0)              │  │
│  │  - Auto-rollback if any gate fails                           │  │
│  │                                                              │  │
│  │  This prevents bad deployments from reaching 100% traffic.   │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 17.9 Security Testing

Security testing is integrated into CI/CD (Section 15) but the async architecture introduces specific attack surfaces that require targeted testing.

| Attack Surface | Test | Method |
|---|---|---|
| **Presigned URL abuse** | Expired URL reuse, URL sharing between tenants, size limit bypass via manipulated Content-Length | Automated pen-test suite against upload endpoint with expired/tampered URLs |
| **Tenant isolation in pipeline** | Document from Tenant A processed, verify Tenant B cannot access results via status polling, webhook interception, or direct S3 path guessing | Automated cross-tenant access tests run on every deployment |
| **Message injection** | Inject crafted SQS message directly (bypassing API) with fake `tenant_id` | Verify workers validate message origin. Messages not signed by the Upload API are rejected. |
| **Webhook SSRF** | Register webhook URL pointing to internal services (169.254.169.254, 10.x.x.x, localhost) | SSRF filter blocks RFC1918, link-local, and metadata endpoints (Section A.9.3). Test with comprehensive blocklist. |
| **Malicious document** | Upload document with embedded scripts, zip bombs, XML entity expansion (XXE) | Validation stage ClamAV + format-specific parsers. Tested with OWASP document attack corpus. |
| **Rate limit bypass** | Distribute requests across multiple API keys, forge tenant headers, exploit token bucket race conditions | Verify Redis-backed rate limiter is atomic (Lua scripts) and tenant identity is derived from JWT, not headers. |
| **Webhook secret exposure** | Verify HMAC secrets are not logged, not included in error responses, not accessible via API without auth | Grep all log outputs during integration tests for secret patterns. Secret-scanning in CI. |

### 17.10 Test Data Management

```
┌──────────────────────────────────────────────────────────────────┐
│              Test Data Strategy                                    │
│                                                                    │
│  Principle: Tests NEVER use production data. All test documents    │
│  are synthetic or anonymized.                                      │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Test Document Generator                                     │  │
│  │                                                              │  │
│  │  Generates documents with known, deterministic content:      │  │
│  │  - PDF with N pages of known text (for NER/extraction        │  │
│  │    verification against expected output)                     │  │
│  │  - Images with known text regions (for OCR verification)     │  │
│  │  - Configurable size (pad with random data to reach target   │  │
│  │    size for load tests)                                      │  │
│  │  - Deterministic SHA-256 (for dedup testing)                 │  │
│  │  - Corrupt variants (for validation failure paths)           │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Test Tenant Provisioning                                    │  │
│  │                                                              │  │
│  │  Each test run creates isolated test tenants:                │  │
│  │  - Unique tenant_id (prefixed: test-{uuid})                 │  │
│  │  - Pre-configured rate limits, webhook endpoints             │  │
│  │  - Auto-cleaned after test run (TTL-based or teardown hook)  │  │
│  │  - Isolated from production tenants via RLS                  │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Environment Parity                                          │  │
│  │                                                              │  │
│  │  Staging environment mirrors production:                     │  │
│  │  - Same Kubernetes manifests (different namespace)            │  │
│  │  - Same Terraform modules (smaller instance sizes)           │  │
│  │  - Same Docker images (same CI pipeline)                     │  │
│  │  - Reduced scale: 1/10th node count, 1/3rd DB instance size │  │
│  │  - Same network topology (VPC peering, security groups)      │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 17.11 Test Execution in CI/CD Pipeline

```
┌──────────────────────────────────────────────────────────────────┐
│              Test Execution Matrix                                  │
│                                                                    │
│  Trigger           │  Test Suites Executed         │  Gate         │
│  ──────────────────┼──────────────────────────────┼──────────     │
│  Every commit       │  Unit tests                   │  Block merge │
│  (feature branch)  │  Lint + type checks            │  if fail     │
│                    │                               │              │
│  Every PR           │  Unit + Component tests        │  Block merge │
│  (to main)         │  Contract tests               │  if fail     │
│                    │  SAST + SCA security scans     │              │
│                    │  E2E smoke (small doc only)    │              │
│                    │                               │              │
│  Merge to main     │  Full E2E suite               │  Block       │
│                    │  DAST scan on staging          │  deployment  │
│                    │  Container image scan          │  if fail     │
│                    │                               │              │
│  Nightly           │  Full E2E (including 2GB doc) │  Alert       │
│  (scheduled)       │  Load test: Baseline scenario │  on-call     │
│                    │  Database performance tests    │  if fail     │
│                    │  Security pen-test suite       │              │
│                    │                               │              │
│  Weekly            │  Full load test suite          │  Report to   │
│  (scheduled)       │  Chaos experiments (3 random) │  engineering │
│                    │  Soak test (8 hours)           │  leads       │
│                    │  DR failover drill (monthly)   │              │
│                    │                               │              │
│  Pre-release       │  Full load test (100K VU)     │  Block       │
│                    │  All chaos experiments         │  release     │
│                    │  Cross-tenant isolation audit  │  if fail     │
│                    │  Full security test suite      │              │
│                    │  Compliance verification       │              │
└──────────────────────────────────────────────────────────────────┘
```

### 17.12 Testing Gaps and Risk Acceptance

No testing strategy covers everything. These are known gaps with accepted risk and compensating controls:

| Gap | Risk | Compensating Control |
|---|---|---|
| **Full 100K concurrent load tests are expensive** and cannot run on every PR | Performance regression may ship | Weekly full-scale tests + baseline load test nightly. Canary rollout catches regressions in production before 100% rollout. |
| **Real GPU inference in tests** is cost-prohibitive for every CI run | ML model integration issues caught late | Component tests use model stubs with realistic latency. Full GPU E2E runs nightly. Model canary deployment catches inference regressions in production. |
| **Multi-region DR failover** cannot be tested continuously | DR procedure may fail when needed | Quarterly DR drills with documented runbooks. Automated infrastructure provisioning tested monthly (Terraform apply to DR region). |
| **True network partitions** are difficult to simulate exactly | Split-brain scenarios may be under-tested | Chaos Mesh network partitions approximate real conditions. Multi-AZ architecture tolerates partial failure by design. |
| **Customer webhook endpoint behavior** is unbounded | Slow/broken consumers may affect system in unexpected ways | Slow lane isolation (Section A.6) limits blast radius. Load tests include simulated slow and broken endpoints. |

---

# Appendix A: Webhook Notification System — Detailed Architecture

This appendix is a standalone deep-dive into the webhook subsystem. It can be read independently of the main document. Cross-references to main sections are noted where relevant.

## A.1 Problem Statement & Requirements

### A.1.1 Functional Requirements

| # | Requirement | Detail |
|---|---|---|
| F1 | Event delivery | Deliver a notification to a user-configured HTTPS endpoint when document processing reaches a terminal state (`completed`, `failed`, `validation_failed`) |
| F2 | Subscription management | Users can register, update, pause, and delete webhook endpoints via API |
| F3 | Event types | Users subscribe to specific event types (not all-or-nothing) |
| F4 | Payload delivery | JSON payload with document metadata, status, result URL |
| F5 | Manual replay | Users can replay any delivery from the last 30 days via dashboard/API |
| F6 | Delivery visibility | Users can see per-delivery status, response code, latency, body (truncated) |

### A.1.2 Non-Functional Requirements

| # | Requirement | Target |
|---|---|---|
| N1 | Throughput | 10K events/min peak (~167/sec), burst to 20K/min |
| N2 | Delivery latency | p99 < 60 seconds from event creation to first delivery attempt |
| N3 | First-attempt success | ≥ 99.0% of deliveries succeed on first attempt |
| N4 | Eventual delivery | ≥ 99.9% of deliveries succeed within retry window (24h) |
| N5 | Ordering | Per-document ordering preserved (no cross-document ordering guarantee) |
| N6 | Exactly-once (consumer) | At-least-once delivery + idempotency keys → consumer can deduplicate |
| N7 | Isolation | A single slow/broken consumer endpoint must not degrade delivery latency for other tenants |
| N8 | Durability | Zero event loss between event creation and terminal state (delivered or DLQ) |

### A.1.3 Capacity Assumptions

| Assumption | Value | Rationale |
|---|---|---|
| Peak completion rate | 10K docs/min | Tied to upstream pipeline throughput (§4.2) |
| Webhooks per tenant | 1-5 endpoints | Most tenants register one; enterprise tenants register multiple |
| Avg fan-out | 1.3 | Average endpoints per event after subscription filtering |
| Effective delivery rate | ~13K/min (217/sec) | 10K events × 1.3 fan-out |
| Avg consumer response time | 200ms | Assumes well-behaved consumers |
| p99 consumer response time | 8s | Tail of slow consumers |
| % slow consumers (>5s) | 15% | Based on industry baseline (Stripe, GitHub webhooks) |
| % broken consumers | 2% | Endpoints that consistently return 5xx or timeout |

---

## A.2 High-Level Component Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        Webhook Subsystem Architecture                        │
│                                                                              │
│  ┌────────────────────┐                                                      │
│  │  Pipeline Completion│    Internal event producer (Temporal completion,    │
│  │  Event Source       │    extraction stage terminal state)                 │
│  └─────────┬──────────┘                                                      │
│            │                                                                 │
│            ▼                                                                 │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │                    Event Ingestion Layer                                │  │
│  │                                                                          │  │
│  │  ┌──────────────┐    ┌─────────────────────┐    ┌──────────────────┐   │  │
│  │  │ Outbox Table  │───►│ Outbox Relay Worker │───►│  Event Log        │   │  │
│  │  │ (PostgreSQL)  │    │ (polls, publishes)  │    │  (Kafka topic,    │   │  │
│  │  │               │    │                     │    │   partitioned by  │   │  │
│  │  │ Transactional │    │ Batch: 500 events   │    │   tenant_id)      │   │  │
│  │  │ with doc      │    │ Interval: 100ms     │    │                   │   │  │
│  │  │ state write   │    │ Mark-as-published   │    │ Retention: 30d    │   │  │
│  │  └──────────────┘    └─────────────────────┘    └──────────────────┘   │  │
│  └──────────────────────────────────────────────────┬─────────────────────┘  │
│                                                      │                        │
│                                                      ▼                        │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │                    Subscription & Fan-Out Layer                         │  │
│  │                                                                          │  │
│  │  ┌──────────────────┐      ┌─────────────────────────────────────────┐ │  │
│  │  │ Fan-Out Consumer  │─────►│ Subscription Matcher                    │ │  │
│  │  │ (Kafka consumer   │      │                                          │ │  │
│  │  │  group)           │      │ Input:  event{type, tenant, doc_id}     │ │  │
│  │  │                   │      │ Lookup: subscription cache (Redis)       │ │  │
│  │  │ Reads event log   │      │ Output: delivery_task per matching       │ │  │
│  │  │ Resolves subs     │      │         endpoint                         │ │  │
│  │  │ Enqueues delivery │      └─────────────────────────────────────────┘ │  │
│  │  │ tasks             │                                                   │  │
│  │  └───────┬──────────┘                                                    │  │
│  │          │                                                               │  │
│  │          ▼                                                               │  │
│  │  ┌──────────────────────────────────────────────────────────────────┐   │  │
│  │  │  Delivery Queues (SQS — lane-per-health-class)                    │   │  │
│  │  │                                                                    │   │  │
│  │  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐            │   │  │
│  │  │  │  fast-lane    │  │  slow-lane    │  │  quarantine  │            │   │  │
│  │  │  │  (healthy     │  │  (degraded    │  │  (broken      │            │   │  │
│  │  │  │   endpoints)  │  │   endpoints)  │  │   endpoints)  │            │   │  │
│  │  │  │               │  │               │  │               │            │   │  │
│  │  │  │ ~85% traffic  │  │ ~13% traffic  │  │ ~2% traffic   │            │   │  │
│  │  │  │ timeout: 10s  │  │ timeout: 30s  │  │ timeout: 30s  │            │   │  │
│  │  │  │ concurrency:  │  │ concurrency:  │  │ concurrency:  │            │   │  │
│  │  │  │   unlimited   │  │   5/endpoint  │  │   1/endpoint  │            │   │  │
│  │  │  └──────────────┘  └──────────────┘  └──────────────┘            │   │  │
│  │  └──────────────────────────────────────────────────────────────────┘   │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                      │                        │
│                                                      ▼                        │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │                    Delivery Layer                                       │  │
│  │                                                                          │  │
│  │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐         │  │
│  │  │  Fast Dispatcher │  │  Slow Dispatcher│  │  Quarantine      │         │  │
│  │  │  Pool (3-50 pods)│  │  Pool (2-10)    │  │  Dispatcher (1-3)│         │  │
│  │  │                  │  │                  │  │                  │         │  │
│  │  │  High concurrency│  │  Limited conn    │  │  Drip delivery   │         │  │
│  │  │  Short timeout   │  │  pool per URL    │  │  1 attempt/min   │         │  │
│  │  └────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘         │  │
│  │           │                     │                     │                   │  │
│  │           └──────────┬──────────┘─────────────────────┘                   │  │
│  │                      │                                                    │  │
│  │                      ▼                                                    │  │
│  │  ┌─────────────────────────────────────────────────────────────────────┐ │  │
│  │  │  HTTP Delivery Engine                                                │ │  │
│  │  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────────────┐  │ │  │
│  │  │  │ HMAC Signer │  │ DNS Resolver│  │ HTTP Client                  │  │ │  │
│  │  │  │             │  │ (cached,    │  │ (TLS 1.2+, cert validation,  │  │ │  │
│  │  │  │ Signs       │  │  SSRF guard)│  │  connection pool, keep-alive)│  │ │  │
│  │  │  │ payload +   │  │             │  │                              │  │ │  │
│  │  │  │ timestamp   │  │ Blocks      │  │ Response recorder            │  │ │  │
│  │  │  │             │  │ private IPs │  │ (status, latency, body-256B) │  │ │  │
│  │  │  └─────────────┘  └─────────────┘  └─────────────────────────────┘  │ │  │
│  │  └─────────────────────────────────────────────────────────────────────┘ │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                      │                        │
│                    ┌─────────────────────────────────┼──────────────┐         │
│                    │                                 │              │         │
│                    ▼                                 ▼              ▼         │
│  ┌─────────────────────┐           ┌─────────────────────┐  ┌─────────────┐  │
│  │  Delivery Log        │           │  Retry Scheduler     │  │ Dead-Letter │  │
│  │  (PostgreSQL)        │           │  (SQS delay queue)   │  │ Queue        │  │
│  │                      │           │                      │  │              │  │
│  │  Every attempt       │           │  Exp backoff:        │  │ After 6      │  │
│  │  recorded:           │           │  1m → 5m → 30m →     │  │ failed       │  │
│  │  - timestamp         │           │  2h → 12h → 24h      │  │ attempts     │  │
│  │  - status_code       │           │                      │  │              │  │
│  │  - latency_ms        │           │  Jitter: ±25%        │  │ Alert +      │  │
│  │  - response_body[256]│           │                      │  │ dashboard    │  │
│  │  - attempt_num       │           │  Re-enqueues to      │  │ entry +      │  │
│  │  - lane              │           │  appropriate lane    │  │ notification │  │
│  │  30-day retention    │           │  based on health     │  │ to user      │  │
│  └─────────────────────┘           └─────────────────────┘  └─────────────┘  │
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Endpoint Health Tracker (Redis)                                        │  │
│  │                                                                          │  │
│  │  Per endpoint URL:                                                       │  │
│  │  - success_count, failure_count (sliding 5-min window)                   │  │
│  │  - p50/p99 latency (t-digest or HDR histogram)                           │  │
│  │  - circuit_state (closed/open/half-open)                                 │  │
│  │  - lane_assignment (fast/slow/quarantine)                                │  │
│  │  - last_success_at, last_failure_at                                      │  │
│  │                                                                          │  │
│  │  Health Classifier (background job, every 30s):                          │  │
│  │  - Reads all endpoint stats                                              │  │
│  │  - Reassigns lane based on rules (see §A.5)                              │  │
│  │  - Updates Redis + emits lane-change event for observability             │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## A.3 Event Durability: Transactional Outbox Pattern

The most critical property: **if a document reaches a terminal state in the database, a webhook event MUST be emitted**. No lost events, no phantom events.

### A.3.1 Why Not Direct Publish?

```
BROKEN (race condition):
┌────────────────────────────────────────────────────────────┐
│  Extraction Worker:                                         │
│                                                             │
│  1. db.execute("UPDATE documents SET status='COMPLETED'")   │
│  2. kafka.publish(event)    ◄── If this fails or worker     │
│                                 crashes here, the DB says   │
│                                 COMPLETED but no event      │
│                                 was emitted. Lost webhook.  │
│                                                             │
│  Reverse order is also broken:                              │
│  1. kafka.publish(event)    ◄── If DB write fails after     │
│  2. db.execute(UPDATE...)       this, consumer receives an  │
│                                 event for a doc that isn't  │
│                                 actually COMPLETED. Phantom.│
└────────────────────────────────────────────────────────────┘
```

### A.3.2 Transactional Outbox Solution

```
Extraction Worker                Outbox Relay                 Kafka
       │                              │                         │
       │  BEGIN TRANSACTION           │                         │
       │  ┌─────────────────────┐     │                         │
       │  │ UPDATE documents     │     │                         │
       │  │ SET status='COMPLETED'│     │                         │
       │  │ WHERE id='doc_123'    │     │                         │
       │  │                       │     │                         │
       │  │ INSERT INTO outbox    │     │                         │
       │  │ (event_id, type,      │     │                         │
       │  │  payload, created_at, │     │                         │
       │  │  published)           │     │                         │
       │  │ VALUES                │     │                         │
       │  │ ('evt_abc', 'doc.    │     │                         │
       │  │  completed', {...},   │     │                         │
       │  │  now(), false)        │     │                         │
       │  └─────────────────────┘     │                         │
       │  COMMIT                       │                         │
       │                              │                         │
       │  ◄── Both rows written        │                         │
       │      atomically, or neither.  │                         │
       │                              │                         │
       │                              │  Every 100ms:           │
       │                              │  SELECT * FROM outbox   │
       │                              │  WHERE published=false  │
       │                              │  ORDER BY created_at    │
       │                              │  LIMIT 500              │
       │                              │  FOR UPDATE SKIP LOCKED │
       │                              │                         │
       │                              │  For each row:          │
       │                              │──────publish───────────►│
       │                              │                         │
       │                              │  UPDATE outbox SET      │
       │                              │  published=true         │
       │                              │  WHERE event_id IN(...) │
       │                              │                         │
       │                              │  (If publish fails,     │
       │                              │   row stays unpublished,│
       │                              │   retried next poll —   │
       │                              │   at-least-once to Kafka)│
```

### A.3.3 Outbox Table Schema

```sql
CREATE TABLE webhook_outbox (
    event_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    event_type      VARCHAR(64) NOT NULL,   -- 'document.processing.completed'
    aggregate_type  VARCHAR(32) NOT NULL,   -- 'document'
    aggregate_id    VARCHAR(64) NOT NULL,   -- 'doc_abc123'
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published       BOOLEAN NOT NULL DEFAULT false,
    published_at    TIMESTAMPTZ
);

-- Index for relay worker polling
CREATE INDEX idx_outbox_unpublished
    ON webhook_outbox (created_at)
    WHERE published = false;

-- Cleanup: Delete published rows older than 7 days (background job)
-- Unpublished rows are NEVER auto-deleted (indicate a stuck relay)
```

### A.3.4 Outbox Relay Scaling

| Config | Value | Rationale |
|---|---|---|
| Relay worker replicas | 3 | `FOR UPDATE SKIP LOCKED` allows concurrent polling without double-publish |
| Poll interval | 100ms | Keeps event-to-Kafka latency under 200ms p99 |
| Batch size | 500 events | Amortizes Kafka producer overhead |
| Lag alert | >5s unpublished age | Indicates relay stuck or Kafka down |

**Relay failure mode:** If all relay workers die, outbox rows accumulate but nothing is lost. When relays restart, they drain the backlog. Monitor `MAX(now() - created_at) WHERE published=false`.

---

## A.4 Event Log (Kafka) — The Source of Truth

The event log is the durable, replayable record of all webhook events. Unlike SQS, Kafka retains events after consumption, enabling replay.

### A.4.1 Topic Configuration

```
Topic: webhook-events

Partitioning:    16 partitions
Partition key:   tenant_id (hash)
Retention:       30 days (time-based)
Replication:     3 (one replica per AZ)
min.insync:      2 (tolerate single broker loss)
Compression:     lz4
```

**Why partition by `tenant_id`:**
- Guarantees per-tenant event ordering (all events for one tenant go to the same partition)
- A tenant's events are processed sequentially by one fan-out consumer instance
- Enables per-tenant replay without scanning all partitions
- Spreads load evenly across consumers (assuming tenants are roughly balanced)

**Why not partition by `document_id`:**
- Would give per-document ordering (which we also want) but loses per-tenant ordering
- Makes per-tenant replay harder (events scattered across partitions)
- `tenant_id` partitioning still preserves per-document ordering as a side effect (same tenant → same partition)

### A.4.2 Event Schema

```json
{
  "event_id": "evt_01HXYZ...",            // ULID (time-sortable)
  "event_type": "document.processing.completed",
  "event_version": "1.0",
  "tenant_id": "tnt_abc",
  "aggregate": {
    "type": "document",
    "id": "doc_123"
  },
  "occurred_at": "2026-02-25T10:30:00.123Z",
  "payload": {
    "document_id": "doc_123",
    "status": "completed",
    "result_url": "https://api.../v1/documents/doc_123/results",
    "metadata": {
      "pages_processed": 142,
      "processing_duration_ms": 34500,
      "extraction_summary": { "entity_count": 27, "confidence": 0.94 }
    }
  }
}
```

**Event types emitted:**

| Event Type | Trigger |
|---|---|
| `document.processing.completed` | Stage 3 (extraction) finishes successfully |
| `document.processing.failed` | Any stage fails permanently (DLQ) |
| `document.validation.failed` | Stage 1 rejects document (invalid format, virus, etc.) |
| `document.processing.started` | Optional — Stage 1 begins (for progress tracking) |

---

## A.5 Subscription & Fan-Out Layer

### A.5.1 Subscription Data Model

```sql
CREATE TABLE webhook_subscriptions (
    subscription_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    endpoint_url    TEXT NOT NULL,
    secret          TEXT NOT NULL,           -- Encrypted at rest (KMS envelope)
    event_types     TEXT[] NOT NULL,         -- ['document.processing.completed', ...]
    enabled         BOOLEAN NOT NULL DEFAULT true,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Health state (denormalized for quick lookup; authoritative source is Redis)
    lane            VARCHAR(16) NOT NULL DEFAULT 'fast',  -- fast/slow/quarantine
    circuit_state   VARCHAR(16) NOT NULL DEFAULT 'closed',

    CONSTRAINT valid_url CHECK (endpoint_url ~ '^https://'),
    CONSTRAINT valid_lane CHECK (lane IN ('fast','slow','quarantine'))
);

CREATE INDEX idx_subs_tenant ON webhook_subscriptions (tenant_id) WHERE enabled = true;
CREATE INDEX idx_subs_lane ON webhook_subscriptions (lane) WHERE enabled = true;
```

### A.5.2 Subscription Cache (Redis)

Looking up subscriptions from PostgreSQL for every event (217/sec peak) is wasteful. Subscriptions change rarely.

```
Redis structure:

Key:   subs:tenant:{tenant_id}
Type:  Hash
Value: {
  "{subscription_id}": "{\"url\":\"https://...\",\"events\":[...],\"secret_ref\":\"...\",\"lane\":\"fast\"}"
}
TTL:   None (invalidated on write)

Invalidation:
- Subscription API writes → PostgreSQL → DEL subs:tenant:{id} → next fan-out rebuilds
- Lane changes (health classifier) → PostgreSQL → HSET update (no full invalidation)
```

**Cache miss handling:** Fan-out consumer falls back to PostgreSQL, then repopulates cache. Expected cache hit rate > 99.9% since subscriptions are stable.

### A.5.3 Fan-Out Consumer Logic

```
For each event consumed from Kafka:

1. Lookup subscriptions for event.tenant_id (Redis → PG fallback)
2. Filter subscriptions where event.event_type IN subscription.event_types
3. For each matching subscription:
   a. Build delivery_task:
      {
        delivery_id:    ULID (new, unique per delivery attempt chain)
        event_id:       event.event_id (for dedup on replay)
        subscription_id: sub.id
        tenant_id:      event.tenant_id
        endpoint_url:   sub.url
        payload:        event.payload (copy — frozen at fan-out time)
        attempt:        0
        max_attempts:   6
      }
   b. Route to lane queue based on sub.lane:
      - 'fast'       → SQS:webhook-delivery-fast
      - 'slow'       → SQS:webhook-delivery-slow
      - 'quarantine' → SQS:webhook-delivery-quarantine
4. Commit Kafka offset only after ALL delivery_tasks enqueued
   (If SQS enqueue fails partway, offset is not committed →
    next poll re-reads event → idempotent: SQS dedup on delivery_id)
```

**Idempotent enqueue:** SQS FIFO queues support content-based deduplication. Using `delivery_id` as the message group ID + deduplication ID ensures that replaying the same Kafka event does not double-enqueue.

---

## A.6 Slow Consumer Isolation: The Lane System

This is the core mechanism addressing **Bottleneck #5** from the main architecture analysis. Without lanes, a single slow consumer can exhaust dispatcher connection pools and delay all other tenants' deliveries.

### A.6.1 Lane Definitions

```
┌──────────────────────────────────────────────────────────────────────┐
│                        Lane Classification                            │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  FAST LANE (healthy endpoints — expected ~85% of endpoints)     │ │
│  │  ┌─────────────────────────────────────────────────────────────┐│ │
│  │  │  Entry criteria:   success_rate >= 95%  AND  p99 < 5s       ││ │
│  │  │  HTTP timeout:     10 seconds                                ││ │
│  │  │  Per-URL conc:     Unlimited (shared pool)                   ││ │
│  │  │  Dispatcher pool:  3-50 pods (KEDA on queue depth)           ││ │
│  │  │  Queue:            Standard SQS (high throughput)            ││ │
│  │  └─────────────────────────────────────────────────────────────┘│ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  SLOW LANE (degraded endpoints — expected ~13%)                 │ │
│  │  ┌─────────────────────────────────────────────────────────────┐│ │
│  │  │  Entry criteria:   70% <= success_rate < 95%                ││ │
│  │  │                    OR  5s <= p99 < 20s                       ││ │
│  │  │  HTTP timeout:     30 seconds                                ││ │
│  │  │  Per-URL conc:     5 (Redis semaphore)                       ││ │
│  │  │  Dispatcher pool:  2-10 pods                                 ││ │
│  │  │  Queue:            FIFO SQS (preserves order under pressure) ││ │
│  │  └─────────────────────────────────────────────────────────────┘│ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  QUARANTINE (broken endpoints — expected ~2%)                   │ │
│  │  ┌─────────────────────────────────────────────────────────────┐│ │
│  │  │  Entry criteria:   success_rate < 70%                        ││ │
│  │  │                    OR  p99 >= 20s                            ││ │
│  │  │                    OR  circuit_state == 'open'               ││ │
│  │  │  HTTP timeout:     30 seconds                                ││ │
│  │  │  Per-URL conc:     1 (strictly serialized)                   ││ │
│  │  │  Delivery rate:    Max 1 attempt/min per endpoint            ││ │
│  │  │  Dispatcher pool:  1-3 pods                                  ││ │
│  │  │  Queue:            FIFO SQS + Redis rate limiter             ││ │
│  │  │  User action:      Email notification on entry to quarantine  ││ │
│  │  └─────────────────────────────────────────────────────────────┘│ │
│  └─────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────┘
```

### A.6.2 Lane Transition State Machine

```
                    success_rate >= 95%
                    AND p99 < 5s
                    (sustained 5 min)
       ┌────────────────────────────────────────┐
       │                                         │
       ▼                                         │
  ┌─────────┐   success_rate < 95%         ┌─────┴────┐
  │  FAST   │   OR p99 >= 5s               │  SLOW    │
  │         │──────────────────────────────►│          │
  │ Default │                               │          │
  └─────────┘                               └─────┬────┘
       ▲                                         │
       │    success_rate >= 95% AND              │ success_rate < 70%
       │    p99 < 5s (sustained 15 min)          │ OR p99 >= 20s
       │    (longer qualification to prevent     │ OR circuit open
       │     flapping)                           │
       │                                         ▼
       │                                   ┌──────────┐
       └───────────────────────────────────│QUARANTINE│
                                           │          │
                                           │ User     │
                                           │ notified │
                                           └──────────┘

Hysteresis: Promotion requires LONGER sustained health than demotion.
This prevents flapping between lanes from a single good/bad minute.
```

### A.6.3 Health Classifier Implementation

Runs as a single-instance background job (leader-elected) every 30 seconds.

```
For each active subscription:

1. Read from Redis (endpoint health keys):
   stats = HGETALL endpoint:health:{url_hash}
   # { success_5m, failure_5m, latency_digest, circuit_state, lane }

2. Compute:
   total = stats.success_5m + stats.failure_5m
   success_rate = stats.success_5m / total  (if total > 0)
   p99 = decode_tdigest(stats.latency_digest).quantile(0.99)

3. Determine target_lane via rules above

4. If target_lane != current_lane:
   - Apply hysteresis check (has endpoint been in current_lane long enough?)
   - If transition allowed:
     - UPDATE webhook_subscriptions SET lane=target_lane WHERE url=...
     - HSET endpoint:health:{url_hash} lane target_lane
     - HSET subs:tenant:{tenant_id} {sub_id} {...lane: target_lane}
     - Emit metric: webhook_lane_transition{from, to, url_hash}
     - If transitioning TO quarantine: enqueue notification email to user
```

### A.6.4 Per-Endpoint Concurrency Control (Slow & Quarantine Lanes)

```
Dispatcher (slow lane):

Before delivery attempt:
  acquired = SET endpoint:sem:{url_hash}:{slot}  "1"  NX  EX 60
             for slot in [0, 1, 2, 3, 4]  # max 5 concurrent
             return first slot that succeeds

If no slot acquired:
  → Re-enqueue delivery_task with 5s delay (don't consume and block)

After delivery (success or failure):
  DEL endpoint:sem:{url_hash}:{slot}

The 60s TTL is a safety net — if a dispatcher crashes mid-delivery,
the slot auto-releases.
```

**Why Redis semaphores, not in-process limits:** Concurrency limits must be global across all dispatcher pods. An in-process limit of 5 per pod × 10 pods = 50 concurrent to one slow endpoint, which defeats the purpose.

---

## A.7 Delivery Engine

### A.7.1 HTTP Delivery Flow

```
Dispatcher Pod                         Consumer Endpoint
      │                                       │
      │  1. Dequeue delivery_task             │
      │                                       │
      │  2. [Slow/Quarantine] Acquire         │
      │     per-URL semaphore                 │
      │                                       │
      │  3. Resolve DNS (cached, SSRF guard)  │
      │     - Reject if IP in private ranges  │
      │     - Reject if IP == our own infra   │
      │                                       │
      │  4. Build signed request              │
      │     - Fetch secret (KMS decrypt,      │
      │       cached 5 min)                   │
      │     - body = JSON(payload)            │
      │     - timestamp = now()               │
      │     - signature = HMAC-SHA256(        │
      │         timestamp + "." + body,       │
      │         secret)                       │
      │                                       │
      │  5. POST                              │
      │     Content-Type: application/json    │
      │     User-Agent: Platform-Webhook/1.0  │
      │     X-Webhook-ID: {delivery_id}       │
      │     X-Webhook-Event: {event_type}     │
      │     X-Webhook-Timestamp: {ts}         │
      │     X-Webhook-Signature: v1={sig}     │
      │     X-Webhook-Attempt: {n}/6          │
      │ ────────────────────────────────────► │
      │                                       │
      │                    Response           │
      │ ◄──────────────────────────────────── │
      │                                       │
      │  6. Interpret response:               │
      │     2xx → SUCCESS                     │
      │     410 Gone → DISABLE subscription   │
      │     4xx (other) → PERMANENT FAILURE   │
      │                    (no retry)         │
      │     5xx, timeout, conn refused        │
      │          → TRANSIENT (retry)          │
      │                                       │
      │  7. Record delivery attempt           │
      │     INSERT INTO delivery_log (...)    │
      │                                       │
      │  8. Update endpoint health (Redis)    │
      │     HINCRBY success_5m OR failure_5m  │
      │     Add latency to t-digest           │
      │                                       │
      │  9. [Slow/Quarantine] Release         │
      │     semaphore                         │
      │                                       │
      │ 10. If transient failure:             │
      │     Enqueue to retry scheduler        │
      │     with exp backoff + jitter         │
```

### A.7.2 Response Classification

| Response | Classification | Action | Rationale |
|---|---|---|---|
| 200-299 | Success | Mark delivered, stop | Consumer confirmed receipt |
| 400, 401, 403, 422 | Permanent failure | Mark failed, → DLQ, **no retry** | Client-side error — retrying won't help |
| 404 | Transient (first 3), then Permanent | Retry 3×, then DLQ | Endpoint may be temporarily misconfigured |
| 408, 429 | Transient | Retry with backoff; honor `Retry-After` header if present | Server overloaded but recoverable |
| 410 Gone | Permanent + **auto-disable subscription** | Mark failed, disable sub, notify user | Consumer explicitly says "stop sending" |
| 5xx | Transient | Retry with backoff | Server error, likely temporary |
| Connection refused / reset | Transient | Retry with backoff | Network or server restart |
| Timeout | Transient | Retry with backoff | Slow server |
| TLS error | Permanent | Mark failed, → DLQ | Cert misconfiguration — user must fix |
| DNS NXDOMAIN | Permanent | Mark failed, → DLQ | Domain doesn't exist — user must fix |

### A.7.3 Retry Scheduler

```
┌────────────────────────────────────────────────────────────────┐
│                     Retry Scheduling                            │
│                                                                 │
│  Attempt  │  Base Delay  │  With ±25% Jitter    │  Cumulative   │
│  ─────────┼──────────────┼──────────────────────┼─────────────  │
│     1     │    1 min     │   45s - 75s           │   ~1 min      │
│     2     │    5 min     │   3.75m - 6.25m       │   ~6 min      │
│     3     │   30 min     │   22.5m - 37.5m       │   ~36 min     │
│     4     │    2 hr      │   1.5h - 2.5h         │   ~2.5 hr     │
│     5     │   12 hr      │   9h - 15h            │   ~14.5 hr    │
│     6     │   24 hr      │   18h - 30h           │   ~38.5 hr    │
│  ─────────┼──────────────┼──────────────────────┼─────────────  │
│   After 6 │      —       │         —             │  → DLQ        │
│                                                                 │
│  Implementation: SQS DelaySeconds (max 15min) for attempts 1-2, │
│  SQS message timer + scheduled Lambda for longer delays.        │
│                                                                 │
│  Jitter purpose: Prevent retry storms. Without jitter, if a     │
│  consumer's endpoint goes down and 1000 deliveries fail at the  │
│  same moment, all 1000 retries fire exactly 1 minute later —    │
│  overwhelming the (possibly still recovering) endpoint.          │
│  ±25% jitter spreads those 1000 retries over a 30-second        │
│  window instead of a single instant.                             │
└────────────────────────────────────────────────────────────────┘
```

### A.7.4 Circuit Breaker (Per Endpoint URL)

Complements the lane system. Lane assignment is a slow feedback loop (30s classifier interval). Circuit breaker is a fast feedback loop (instant trip on failure burst).

```
┌────────────────────────────────────────────────────────────────┐
│          Per-Endpoint Circuit Breaker                           │
│                                                                 │
│  State stored in Redis: endpoint:circuit:{url_hash}             │
│  { state: closed|open|half_open, opened_at, half_open_probes }  │
│                                                                 │
│  ┌──────────┐  10 consecutive failures  ┌──────────┐           │
│  │  CLOSED  │ ────────────────────────► │   OPEN   │           │
│  │          │  (within any window)      │          │           │
│  │ Deliver  │                           │ Reject   │           │
│  │ normally │                           │ instantly│           │
│  └────┬─────┘                           │ for 60s  │           │
│       │                                 └────┬─────┘           │
│       │                                      │                 │
│       │ All 3 probes succeed                 │ 60s elapsed     │
│       │                                      │                 │
│       │         ┌────────────────────────────▼────┐            │
│       └─────────┤        HALF-OPEN                │            │
│                 │  Allow 3 probe deliveries.      │            │
│                 │  Block all others (re-enqueue   │            │
│                 │  with 60s delay).               │            │
│                 │                                 │            │
│                 │  Any probe fails → OPEN again   │            │
│                 │  (reset 60s timer)              │            │
│                 └─────────────────────────────────┘            │
│                                                                 │
│  When OPEN:                                                     │
│  - New deliveries to this endpoint are NOT attempted            │
│  - They are re-enqueued with 60s delay (don't burn retry count) │
│  - This prevents wasting retry budget on a known-dead endpoint  │
│  - Health classifier will move endpoint to quarantine lane      │
│    within 30s (circuit open is a quarantine entry criterion)    │
└────────────────────────────────────────────────────────────────┘
```

---

## A.8 Delivery Log & Replay

### A.8.1 Delivery Log Schema

```sql
CREATE TABLE webhook_deliveries (
    delivery_id     UUID PRIMARY KEY,
    event_id        UUID NOT NULL,          -- FK to outbox/Kafka event
    subscription_id UUID NOT NULL,
    tenant_id       UUID NOT NULL,

    endpoint_url    TEXT NOT NULL,          -- Frozen at fan-out time
    payload         JSONB NOT NULL,         -- Frozen at fan-out time

    status          VARCHAR(16) NOT NULL,   -- pending/delivered/failed/dlq
    lane            VARCHAR(16) NOT NULL,   -- Which lane handled it

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,

    -- Every delivery has 1..N attempts
    CONSTRAINT valid_status CHECK (status IN ('pending','delivered','failed','dlq'))
);

CREATE TABLE webhook_delivery_attempts (
    attempt_id      BIGSERIAL PRIMARY KEY,
    delivery_id     UUID NOT NULL REFERENCES webhook_deliveries(delivery_id),
    attempt_number  SMALLINT NOT NULL,      -- 1..6

    attempted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    response_status SMALLINT,               -- NULL if no response (timeout/conn)
    response_body   VARCHAR(256),           -- Truncated to 256 bytes
    latency_ms      INTEGER,
    error_class     VARCHAR(32),            -- timeout/conn_refused/tls/dns/http_4xx/http_5xx

    UNIQUE (delivery_id, attempt_number)
);

-- Indexes for dashboard queries
CREATE INDEX idx_deliveries_tenant_created
    ON webhook_deliveries (tenant_id, created_at DESC);
CREATE INDEX idx_deliveries_status
    ON webhook_deliveries (tenant_id, status)
    WHERE status IN ('failed', 'dlq');
CREATE INDEX idx_deliveries_event
    ON webhook_deliveries (event_id);

-- Partitioning: Range-partitioned by created_at (monthly partitions)
-- Old partitions dropped after 30 days.
```

**Why freeze `payload` and `endpoint_url` at fan-out time:** If the user changes their webhook URL or we change the event schema, historical deliveries and replays must use the **original** values. Replay fidelity matters.

### A.8.2 Manual Replay

Users and operators can replay any delivery from the last 30 days.

```
API: POST /v1/webhook-deliveries/{delivery_id}/replay

Behavior:
1. Lookup original delivery record (must exist, < 30 days old)
2. Create NEW delivery record:
   - new delivery_id (ULID)
   - same event_id (so consumer can dedup if desired)
   - same payload (frozen original)
   - endpoint_url = CURRENT subscription URL (not frozen)
     ◄── Key difference: replay uses current URL so user can
         fix their endpoint and replay failed deliveries
   - attempt = 0 (fresh retry budget)
3. Enqueue to fast-lane (replay is operator-initiated, assume
   endpoint is now healthy)

Bulk replay:
POST /v1/webhook-deliveries/replay
{ "filter": { "status": "dlq", "subscription_id": "...",
              "created_after": "..." } }

Enqueues up to 1000 replays per call. Paginated for larger sets.
```

### A.8.3 Event Log Replay (Disaster Recovery)

If the entire delivery queue system loses state, the Kafka event log (30-day retention) allows full reconstruction.

```
Operator command: replay-events --from 2026-02-20T00:00:00Z

1. Spin up a one-off fan-out consumer with a new consumer group ID
2. Seek to the specified timestamp offset
3. Consume all events from that point forward
4. For each event, run normal fan-out logic BUT:
   - Check delivery_log: if event_id + subscription_id already
     has status='delivered', SKIP (don't double-deliver)
   - This makes replay idempotent
5. On completion, dispose of the temporary consumer group
```

---

## A.9 Security Model

### A.9.1 Request Signing (HMAC-SHA256)

```
Signature construction:

  signed_payload = {timestamp} + "." + {request_body_bytes}
  signature = hex(HMAC-SHA256(signed_payload, subscription_secret))

Request headers:

  X-Webhook-Timestamp: 1708862400
  X-Webhook-Signature: v1=a8b7c6d5e4f3...

Consumer verification (pseudocode):

  received_ts = request.header("X-Webhook-Timestamp")
  received_sig = request.header("X-Webhook-Signature").strip_prefix("v1=")

  # 1. Timestamp freshness (replay attack protection)
  if abs(now() - received_ts) > 300 seconds:
      reject("stale timestamp")

  # 2. Recompute signature
  expected = hex(hmac_sha256(received_ts + "." + request.body, MY_SECRET))

  # 3. Constant-time comparison
  if not constant_time_equals(expected, received_sig):
      reject("invalid signature")

  accept()
```

**Why `timestamp + "." + body` and not just `body`:**
- Including timestamp in the signed content prevents **replay attacks** where an attacker captures a valid webhook and replays it later
- The 5-minute tolerance window allows for clock skew between our servers and the consumer's
- The `v1=` prefix allows future signature scheme migration without breaking existing consumers (can send both `v1=...,v2=...` during transition)

### A.9.2 Secret Rotation

```
Subscription secret lifecycle:

1. User creates subscription → we generate a random 32-byte secret,
   show it ONCE, store encrypted (KMS envelope encryption)

2. Rotation (user-initiated or forced by us on suspected compromise):

   POST /v1/webhook-subscriptions/{id}/rotate-secret

   Response: { "new_secret": "whsec_..." }  (shown once)

   Grace period: 24 hours
   During grace: We sign with BOTH old and new secret:
     X-Webhook-Signature: v1={sig_new},v1={sig_old}

   Consumer can verify against either. After 24h, old secret
   is purged, only new signature sent.

3. Secrets are NEVER logged, NEVER included in delivery_log,
   NEVER sent to observability systems.
```

### A.9.3 SSRF Prevention

Webhooks are a classic SSRF vector — a malicious user registers `http://169.254.169.254/latest/meta-data/` or an internal IP to exfiltrate metadata or scan internal networks.

```
┌──────────────────────────────────────────────────────────────────┐
│                   SSRF Guard (applied at two points)              │
│                                                                   │
│  At subscription registration:                                    │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │  1. URL must be https:// (no http, no other schemes)         │ │
│  │  2. Hostname must NOT be an IP literal                        │ │
│  │     (forces DNS resolution, which we control)                 │ │
│  │  3. Hostname must have a public TLD (no .local, .internal)   │ │
│  │  4. Port must be 443 (optionally 8443 for enterprise)        │ │
│  │  5. Synchronous verification ping (see A.9.4)                 │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  At every delivery attempt (DNS rebinding protection):            │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │  1. Resolve hostname → IP (use our resolver, cache 60s)       │ │
│  │  2. Block if resolved IP is in:                                │ │
│  │     - 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 (RFC1918)    │ │
│  │     - 127.0.0.0/8, 169.254.0.0/16 (loopback, link-local)     │ │
│  │     - 100.64.0.0/10 (CGNAT)                                   │ │
│  │     - fc00::/7, fe80::/10, ::1 (IPv6 private/loopback)       │ │
│  │     - Our own VPC CIDR ranges                                 │ │
│  │     - Cloud metadata IPs (169.254.169.254, etc.)             │ │
│  │  3. Connect to the RESOLVED IP (not hostname) with Host      │ │
│  │     header = original hostname                                │ │
│  │     ◄── Prevents DNS rebinding: attacker's DNS returns a     │ │
│  │         valid public IP at registration, then switches to    │ │
│  │         an internal IP at delivery time. By connecting to    │ │
│  │         the IP we resolved (and validated), rebinding fails. │ │
│  │  4. Do NOT follow HTTP redirects (3xx → treat as failure)    │ │
│  │     ◄── Prevents redirect-to-internal-IP attacks             │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  Dispatcher network isolation:                                    │
│  - Dispatcher pods run in a dedicated subnet with an egress-only │
│    NAT gateway. Security Group allows outbound 443 only.          │
│  - No route to internal services (RDS, Redis, etc.) from this    │
│    subnet. Even if SSRF guard fails, network topology blocks.    │
└──────────────────────────────────────────────────────────────────┘
```

### A.9.4 Endpoint Verification Challenge

Before enabling a subscription, prove the user controls the endpoint.

```
Registration flow:

1. User: POST /v1/webhook-subscriptions
         { "url": "https://user.example.com/hooks", ... }

2. Us:   Generate verification_token (random 32 bytes, base64)
         Store subscription with status='pending_verification'

3. Us:   POST https://user.example.com/hooks
         X-Webhook-Event: subscription.verification
         { "verification_token": "abc123...",
           "challenge": "respond with this token in body" }

4. User's endpoint MUST respond:
         200 OK
         Body: { "verification_token": "abc123..." }

5. Us:   If token matches → status='active'
         If no match / timeout (10s) → status='verification_failed'
                                        User must retry registration.

This prevents:
- Registering endpoints the user doesn't control (spam vector)
- Typos in URL that send data to the wrong recipient
```

---

## A.10 Scaling & Capacity Planning

### A.10.1 Throughput Math

```
Input:  167 events/sec × 1.3 fan-out = 217 deliveries/sec peak

Lane distribution (based on assumptions in §A.1.3):
  Fast lane:       217 × 0.85 = ~184 deliveries/sec
  Slow lane:       217 × 0.13 = ~28 deliveries/sec
  Quarantine:      217 × 0.02 = ~4 deliveries/sec

Fast lane sizing:
  Avg response time: 200ms → 1 concurrent connection handles 5 req/sec
  Need: 184 / 5 = ~37 concurrent connections cluster-wide
  Per pod: 50 connections in pool → single pod could handle this
  But: p99 = 8s means worst-case a connection is tied up 8 seconds
       At p99, 1 connection handles 0.125 req/sec
       Worst-case: 184 / 0.125 = 1,472 connections needed (burst)
  Sizing: 30 pods × 50 connections = 1,500 connection capacity
  KEDA:   min=3, max=50, target: fast-lane queue depth < 100

Slow lane sizing:
  Per-URL concurrency cap = 5, avg response 8s
  Per-URL throughput cap: 5 / 8 = 0.625 deliveries/sec/URL
  Expected distinct slow URLs: ~13% of (say) 5000 endpoints = ~650
  Aggregate cap: 650 × 0.625 = 406 deliveries/sec capacity
  Actual load: 28/sec → 7% utilization. Comfortable.
  Sizing: 5 pods × 20 connections, min=2, max=10

Quarantine sizing:
  Rate-limited to 1/min/URL. Expected ~100 URLs.
  Aggregate: 100/min = 1.67/sec
  Actual load: 4/sec → queue will grow until lane transitions or
               deliveries hit DLQ after 6 attempts.
  THIS IS INTENTIONAL — quarantine is not supposed to keep up.
  Its job is to drip-feed a minimum of attempts while protecting
  the rest of the system.
  Sizing: 2 pods, min=1, max=3
```

### A.10.2 Dispatcher Pod Sizing

| Lane | Min | Max | KEDA trigger | HTTP timeout | Conn pool/pod |
|---|---|---|---|---|---|
| Fast | 3 | 50 | Queue depth > 100 | 10s | 50 |
| Slow | 2 | 10 | Queue depth > 50 | 30s | 20 |
| Quarantine | 1 | 3 | Queue depth > 500 | 30s | 5 |

### A.10.3 Burst Handling

```
Scenario: A large enterprise tenant finishes processing 5,000 documents
          within a 2-minute window (batch upload completed).

Impact:
  5,000 events in 120s = 42 events/sec burst → 55 deliveries/sec
  (on top of baseline 217/sec) = 272/sec peak

Fast lane absorbs this easily (sized for 1,500 connections).
No special handling needed for this magnitude.

Scenario: Same burst, but the tenant's single webhook endpoint is slow (6s).

Impact:
  Without lanes: 5,000 deliveries × 6s hold time = 30,000 connection-seconds
                 spread over 120s = 250 connections tied up continuously.
                 At 30 pods × 50 conn = 1,500 total, that's 17% of
                 capacity burned on ONE slow endpoint.
                 Other tenants see latency increase.

  With lanes:    After ~10 deliveries at 6s each (>5s p99 threshold),
                 health classifier demotes endpoint to slow lane.
                 Slow lane caps at 5 concurrent → max 5 connections tied
                 up (0.33% of fast-lane capacity — no impact on others).
                 The tenant's own deliveries queue up in slow lane and
                 drain at 5/6 = 0.83/sec → 5,000 deliveries take
                 ~100 minutes instead of 2.
                 This is the intended trade-off: the slow tenant pays
                 the latency cost of their own slow endpoint.
```

---

## A.11 Observability

### A.11.1 Key Metrics

| Metric | Type | Labels | Alert threshold |
|---|---|---|---|
| `webhook_events_published_total` | Counter | `event_type` | — |
| `webhook_outbox_lag_seconds` | Gauge | — | > 5s → page |
| `webhook_fanout_lag_seconds` | Gauge | — | > 30s → page |
| `webhook_deliveries_total` | Counter | `lane, status, event_type` | — |
| `webhook_delivery_latency_seconds` | Histogram | `lane` | p99 > 60s → warn |
| `webhook_http_response_total` | Counter | `lane, status_code_class` | 5xx rate > 5% → warn |
| `webhook_retries_total` | Counter | `attempt_number` | — |
| `webhook_dlq_total` | Counter | `event_type` | > 0.1% of deliveries → warn |
| `webhook_circuit_state` | Gauge (0/1/2) | `url_hash` | open > 10 URLs → warn |
| `webhook_lane_transitions_total` | Counter | `from_lane, to_lane` | quarantine entries > 10/min → warn |
| `webhook_endpoint_health_score` | Gauge | `url_hash` | — (dashboard only) |

### A.11.2 User-Facing Dashboard

```
┌────────────────────────────────────────────────────────────────────┐
│                  Webhook Dashboard (per tenant)                     │
│                                                                     │
│  ┌────────────────────────────────────────────────────────────────┐│
│  │  Subscription: https://user.example.com/hooks        [Edit]    ││
│  │  Status: ● Active (fast lane)                                  ││
│  │  Health: 99.2% success rate | p50: 180ms | p99: 1.2s           ││
│  │  Events: document.processing.completed, document.failed         ││
│  │                                                                ││
│  │  Last 24h:  [▁▂▂▃▃▄▄▅▅▆▆▇▇█▇▆▅▄▃▂▁]  2,847 delivered          ││
│  │                                          12 failed              ││
│  │                                          3 in DLQ               ││
│  └────────────────────────────────────────────────────────────────┘│
│                                                                     │
│  ┌────────────────────────────────────────────────────────────────┐│
│  │  Recent Deliveries                              [Filter] [↻]    ││
│  │  ───────────────────────────────────────────────────────────── ││
│  │  ✓ 10:34:22  doc.completed  doc_abc  201  187ms  [View][Replay]││
│  │  ✓ 10:34:01  doc.completed  doc_def  200  203ms  [View][Replay]││
│  │  ✗ 10:33:45  doc.completed  doc_ghi  500  8.2s   [View][Replay]││
│  │    └─ Attempt 1: 500 "Internal Server Error" (8,201ms)         ││
│  │    └─ Attempt 2: 200 (190ms) — delivered on retry               ││
│  │  ⚠ 10:32:10  doc.failed     doc_jkl  DLQ  —      [View][Replay]││
│  │    └─ All 6 attempts failed (502, 502, timeout, 503, 503, 504) ││
│  │  ───────────────────────────────────────────────────────────── ││
│  │                                              [Load more (1-50)] ││
│  └────────────────────────────────────────────────────────────────┘│
│                                                                     │
│  ┌────────────────────────────────────────────────────────────────┐│
│  │  Actions                                                        ││
│  │  [Test Webhook]  Sends a test event to verify endpoint          ││
│  │  [Rotate Secret] Generates new signing secret (24h grace)       ││
│  │  [Pause]         Stop deliveries (events still logged for 30d)  ││
│  │  [Replay All DLQ] Re-attempt all dead-letter deliveries          ││
│  └────────────────────────────────────────────────────────────────┘│
└────────────────────────────────────────────────────────────────────┘
```

---

## A.12 Failure Modes & Mitigations

| Failure | Detection | Blast radius | Mitigation |
|---|---|---|---|
| **Kafka cluster down** | Producer errors, consumer lag | All new events buffered in outbox table | Outbox relay stops publishing (idempotent retry). Events accumulate in PG outbox. On Kafka recovery, relay drains backlog. **Zero loss.** Alert at 5s outbox lag. |
| **All dispatcher pods crash** | SQS queue depth grows | Delivery latency increases | KEDA scales new pods. SQS retains messages (4-day retention). On recovery, pods drain queue. **Zero loss.** |
| **Redis cluster down** | Redis connection errors | Lane routing breaks, semaphores fail, health tracking stops | **Fail-open:** Route all deliveries to fast lane. Skip semaphore check. Health tracking resumes on Redis recovery (5-min sliding window self-heals). Temporary loss of slow-consumer isolation — acceptable for short outages. |
| **Single slow consumer endpoint** | p99 > 5s for that URL | That URL only (lane system isolates) | Demoted to slow lane within 30s. Per-URL concurrency cap prevents fast-lane impact. |
| **Mass consumer outage** (e.g., AWS us-east-1 outage affects 30% of consumer endpoints) | Failure rate spike across many URLs | High retry volume, DLQ growth | Circuit breakers trip per-URL, reducing wasted attempts. Retry jitter prevents synchronized retry storms. SQS absorbs retry volume. Alert on DLQ rate. |
| **Outbox relay stuck** | Outbox lag > 5s | All events delayed | Multiple relay replicas with `FOR UPDATE SKIP LOCKED`. K8s liveness probe restarts stuck pods. |
| **PostgreSQL down (delivery log)** | DB connection errors | Can't record attempts | **Fail-open:** Attempt delivery anyway, skip logging. Log attempt to local disk, replay to DB on recovery. Prefer delivery over audit completeness. |
| **DNS resolution slow/failing** | DNS timeouts | Deliveries to affected hostnames delayed | 60s DNS cache. On cache miss + resolver down, fail fast (don't hang). Retry schedule handles recovery. |
| **SSRF guard false positive** (legitimate endpoint on Cloudflare IP that's adjacent to blocked range) | User reports undeliverable | Single subscription | Allowlist mechanism for verified enterprise endpoints. Manual review process. |
| **Secret decryption fails** (KMS throttled/down) | KMS errors | Can't sign requests | 5-min in-memory secret cache per dispatcher. KMS calls happen on cache miss only (~once per subscription per 5 min). If KMS down, cached secrets continue working. Cold subscriptions fail until KMS recovers. |

---

## A.13 Cost Estimate (Webhook Subsystem)

At 217 deliveries/sec sustained, ~560M deliveries/month.

| Component | Spec | Monthly (USD) |
|---|---|---|
| Kafka (MSK) | 3 brokers × m5.large, 30-day retention ~50GB | ~$450 |
| SQS | ~600M messages (delivery + retry) × $0.40/M | ~$240 |
| Dispatcher pods (fast) | avg 10 pods × m6i.large equivalent | ~$650 |
| Dispatcher pods (slow + quarantine) | avg 5 pods | ~$325 |
| Fan-out consumer pods | 3 pods × m6i.large | ~$195 |
| Outbox relay pods | 3 pods × t3.medium | ~$75 |
| Health classifier | 1 pod × t3.small | ~$15 |
| Redis (endpoint health + semaphores) | Shared with main cluster (§8) | Allocated: ~$200 |
| PostgreSQL (delivery log) | Shared with main cluster (§8) | Allocated: ~$500 |
| Data transfer (outbound to consumer endpoints) | ~560M × 2KB avg = ~1.1TB/month × $0.09/GB | ~$100 |
| **Total** | | **~$2,750/month** |

At 100K users: **~$0.028/user/month** for the webhook subsystem. Negligible relative to GPU compute costs.

---

## A.14 Key Design Decisions & Trade-offs

| Decision | Chosen | Alternative | Rationale |
|---|---|---|---|
| **Event durability** | Transactional outbox → Kafka | Dual-write (DB + queue) | Outbox eliminates lost/phantom event race. Dual-write is fundamentally broken under partial failure. |
| **Event log** | Kafka (30-day retention) | SQS only | Kafka retention enables replay. SQS consumes-and-deletes. DR requires replayability. |
| **Lane system** | 3 lanes with health-based routing | Single queue + per-URL semaphore | Lanes separate resource pools — a slow endpoint can't exhaust fast-lane connections. Single queue with semaphores still competes for dispatcher threads. |
| **Concurrency control** | Redis distributed semaphore | In-process limit | Limit must be cluster-wide. In-process limit × N pods = N× the intended cap. |
| **Circuit breaker scope** | Per endpoint URL | Per tenant | URL granularity: a tenant with one broken and one healthy endpoint shouldn't have both penalized. |
| **Retry ownership** | SQS delay queue + scheduled requeue | In-process retry loop | In-process retry ties up dispatcher threads and loses state on pod restart. Queue-based retry survives restarts. |
| **Signature scheme** | HMAC-SHA256 over `timestamp + body` | HMAC over body only | Timestamp inclusion prevents replay attacks without requiring consumer to track seen IDs. |
| **SSRF defense** | Registration-time + delivery-time checks | Registration-time only | DNS rebinding defeats registration-only checks. Must re-validate resolved IP on every delivery. |
| **Delivery log storage** | PostgreSQL (30-day partitioned) | DynamoDB / time-series DB | Strong consistency for "has this been delivered?" queries. Relational joins for dashboard. Partitioning handles volume. |
| **Replay payload source** | Frozen at fan-out (stored in delivery log) | Regenerate from current document state | Replay fidelity — consumer receives identical bytes. Current-state regeneration may produce different payload if extraction re-runs. |
| **Endpoint verification** | Challenge-response on registration | Trust user input | Prevents spam (registering endpoints user doesn't own) and typos (silent data leak to wrong recipient). |

---

## A.15 Summary

The webhook subsystem is a **durable, isolated, self-healing** delivery platform with these properties:

| Property | Mechanism |
|---|---|
| **Zero event loss** | Transactional outbox ensures event emission is atomic with document state change. Kafka replication + SQS durability throughout the pipeline. |
| **Slow-consumer isolation** | Three-lane architecture (fast/slow/quarantine) with separate dispatcher pools and per-URL concurrency caps. A broken consumer degrades only their own deliveries. |
| **Automatic recovery** | Health classifier promotes endpoints back to fast lane when they recover. Circuit breakers reset after cooldown. No manual intervention needed for transient consumer outages. |
| **Replay** | 30-day Kafka retention + delivery log enables per-delivery or bulk replay. Idempotent replay (delivered events skipped). |
| **Security** | HMAC-SHA256 signing with timestamp (replay attack prevention), 24h secret rotation grace period, layered SSRF defense (registration + delivery-time + network isolation), endpoint ownership verification. |
| **Visibility** | Per-delivery attempt logging (status, latency, response body snippet), user-facing dashboard with health score and replay controls. |
| **Cost** | ~$2,750/month at 100K users (~$0.028/user/month). |

---

# Appendix B: ML Processing Pipeline — Detailed Architecture

This appendix is a standalone deep-dive into the ML inference subsystem. It directly addresses **Bottleneck #1** (GPU throughput mismatch) identified in the main architecture analysis by introducing chunked processing, dynamic batching, tiered routing, and separated inference serving.

## B.1 Problem Statement & Requirements

### B.1.1 Functional Requirements

| # | Requirement | Detail |
|---|---|---|
| F1 | Document preprocessing | Normalize format, decode, split into processable units |
| F2 | OCR | Extract text from scanned/image pages |
| F3 | Layout analysis | Detect tables, headers, paragraphs, forms |
| F4 | NLP/NER | Named entity recognition, classification, semantic tagging |
| F5 | Custom model inference | Domain-specific predictions (configurable per tenant) |
| F6 | Post-processing | Aggregate page-level results into document-level output, confidence scoring |
| F7 | Result assembly | Structured JSON output with entity positions, page references, confidence |

### B.1.2 Non-Functional Requirements

| # | Requirement | Target |
|---|---|---|
| N1 | Throughput | Process 167 docs/sec at peak (10K/min) |
| N2 | Latency (small docs <10MB) | p95 < 2 minutes |
| N3 | Latency (large docs 2GB) | p95 < 30 minutes |
| N4 | GPU utilization | > 70% during active processing (not idle waiting for I/O) |
| N5 | Memory safety | 2GB document must never require >16GB pod memory |
| N6 | Model availability | ≥ 99.9% (inference service uptime) |
| N7 | Zero data loss | Partial processing state recoverable after worker crash |
| N8 | Model rollback | Revert to previous model version in < 5 minutes |

### B.1.3 Why the Naïve Approach Fails

```
NAÏVE: "One GPU pod per document, process end-to-end"

Problem 1: Memory
  2GB PDF → decode to images → 500 pages × 3000×2000px × 3 channels × float32
  = 500 × 72MB = 36GB raw image data. Does not fit in GPU memory (24GB).

Problem 2: GPU idle time
  Document lifecycle: download (5s) → decode (8s) → OCR (60s) → NLP (20s)
  GPU is idle during download + decode = 13s of 93s = 14% waste per doc.
  Worse: OCR batches of size 1 use <10% of GPU compute.

Problem 3: Throughput
  At 93s/doc on one GPU, one GPU handles 0.65 docs/min.
  Need 167 docs/sec = 10,000 docs/min → would need ~15,000 GPU instances.
  At $1/hr/GPU → $10.8M/month. Not viable.

Problem 4: Heterogeneous compute
  Preprocessing (format decode) needs CPU, not GPU. Post-processing
  (JSON assembly) needs CPU. Running these on a GPU instance wastes
  the GPU while CPU work happens.
```

**The architecture below solves all four by decoupling stages, chunking documents, and batching inference across documents.**

---

## B.2 High-Level ML Pipeline Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         ML Processing Pipeline                                │
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Orchestration Layer (Temporal workflow per document)                   │  │
│  │  Tracks: stage completion, page-level progress, checkpoints             │  │
│  └───────────────────────────────┬────────────────────────────────────────┘  │
│                                   │                                           │
│  ┌────────────────────────────────▼───────────────────────────────────────┐  │
│  │  STAGE 1: Preprocessing & Chunking (CPU-only workers)                   │  │
│  │                                                                          │  │
│  │  ┌────────────┐   ┌────────────┐   ┌────────────┐   ┌──────────────┐   │  │
│  │  │  Download  │──►│  Decode &  │──►│  Page      │──►│  Route       │   │  │
│  │  │  from S3   │   │  Normalize │   │  Splitter  │   │  Classifier  │   │  │
│  │  │  (stream)  │   │            │   │            │   │              │   │  │
│  │  │            │   │ PDF→images │   │ One S3 obj │   │ Text-native  │   │  │
│  │  │            │   │ DOCX→text  │   │ per page   │   │ → skip OCR   │   │  │
│  │  │            │   │ Images→PNG │   │            │   │              │   │  │
│  │  │            │   │            │   │ Manifest:  │   │ Scanned      │   │  │
│  │  │            │   │            │   │ {doc_id,   │   │ → OCR path   │   │  │
│  │  │            │   │            │   │  pages:[],│   │              │   │  │
│  │  │            │   │            │   │  type}    │   │ Simple doc   │   │  │
│  │  │            │   │            │   │            │   │ → fast path  │   │  │
│  │  └────────────┘   └────────────┘   └────────────┘   └──────────────┘   │  │
│  │  Pods: 5-100 | CPU: 4 cores | Mem: 8GB | Spot OK | Scales on queue      │  │
│  └──────────────────────────────────────┬──────────────────────────────────┘  │
│                                          │                                    │
│                    ┌─────────────────────┼────────────────────┐               │
│                    │                     │                    │               │
│  ┌─────────────────▼──────┐  ┌───────────▼────────┐  ┌────────▼───────────┐  │
│  │  FAST PATH              │  │  OCR PATH           │  │  HYBRID PATH       │  │
│  │  (text-native,          │  │  (scanned/image,    │  │  (mixed: some      │  │
│  │   small docs)           │  │   or image-heavy)   │  │   pages text,       │  │
│  │                         │  │                     │  │   some scanned)     │  │
│  │  Skip Stages 2-3        │  │  Full pipeline       │  │                    │  │
│  │  → directly to NLP      │  │  Stages 2-5          │  │  Per-page routing  │  │
│  │                         │  │                     │  │  decision           │  │
│  │  ~40% of docs           │  │  ~35% of docs        │  │  ~25% of docs      │  │
│  │  Latency: <30s          │  │  Latency: 2-30 min  │  │  Latency: 1-15 min │  │
│  └─────────────────────────┘  └──────────┬──────────┘  └────────┬──────────┘  │
│                                           │                       │           │
│  ┌────────────────────────────────────────▼───────────────────────▼────────┐  │
│  │  STAGE 2: OCR Inference (GPU workers, batched)                           │  │
│  │                                                                          │  │
│  │  ┌──────────────────────┐        ┌──────────────────────────────────┐   │  │
│  │  │  Page Queue          │───────►│  OCR Inference Server (Triton)   │   │  │
│  │  │  (SQS per-priority)  │        │                                   │   │  │
│  │  │                      │        │  ┌─────────────────────────────┐ │   │  │
│  │  │  Tasks: {doc_id,     │        │  │  Dynamic Batcher            │ │   │  │
│  │  │   page_num,          │        │  │  max_batch: 32 pages        │ │   │  │
│  │  │   s3_page_path}      │        │  │  max_wait: 50ms             │ │   │  │
│  │  │                      │        │  │  Collects pages across      │ │   │  │
│  │  │  Pages from MULTIPLE │        │  │  MULTIPLE documents into    │ │   │  │
│  │  │  documents interleave│        │  │  one GPU batch              │ │   │  │
│  │  │  → batch across docs │        │  └─────────────────────────────┘ │   │  │
│  │  │                      │        │                                   │   │  │
│  │  └──────────────────────┘        │  ┌─────────────────────────────┐ │   │  │
│  │                                  │  │  OCR Model                   │ │   │  │
│  │  Result: page text               │  │  (e.g., PaddleOCR, Tesseract-│ │   │  │
│  │  written to S3 as                │  │   compatible transformer)    │ │   │  │
│  │  s3://.../doc/page_N_ocr.json    │  │  GPU: A10G / L4              │ │   │  │
│  │                                  │  └─────────────────────────────┘ │   │  │
│  │                                  └───────────────────────────────────┘  │  │
│  │  Pods: 2-30 (GPU) | Mem: 16GB | VRAM: 24GB | Spot+on-demand mix         │  │
│  └──────────────────────────────────────┬──────────────────────────────────┘  │
│                                          │                                    │
│  ┌────────────────────────────────────────▼──────────────────────────────────┐  │
│  │  STAGE 3: Layout Analysis (GPU workers, batched) — optional               │  │
│  │                                                                            │  │
│  │  Same pattern as OCR: page queue → Triton server → batched inference      │  │
│  │  Model: LayoutLM / DiT — detects tables, headers, forms, reading order    │  │
│  │  Output: s3://.../doc/page_N_layout.json                                  │  │
│  │                                                                            │  │
│  │  Pods: 1-10 (GPU) | Can share GPU nodes with OCR (different model slots)  │  │
│  └──────────────────────────────────────┬──────────────────────────────────┘  │
│                                          │                                    │
│  ┌────────────────────────────────────────▼──────────────────────────────────┐  │
│  │  STAGE 4: NLP / NER / Classification (GPU workers, batched)               │  │
│  │                                                                            │  │
│  │  ┌──────────────────────┐        ┌──────────────────────────────────┐    │  │
│  │  │  Text Chunk Queue    │───────►│  NLP Inference Server (Triton)   │    │  │
│  │  │                      │        │                                   │    │  │
│  │  │  Input: page text    │        │  ┌─────────────────────────────┐ │    │  │
│  │  │  (from OCR or native │        │  │  Text Chunker               │ │    │  │
│  │  │   extraction)        │        │  │  Split into 512-token       │ │    │  │
│  │  │                      │        │  │  overlapping windows        │ │    │  │
│  │  │  Tasks: {doc_id,     │        │  └─────────────────────────────┘ │    │  │
│  │  │   page_num,          │        │                                   │    │  │
│  │  │   text_s3_path}      │        │  ┌─────────────────────────────┐ │    │  │
│  │  │                      │        │  │  Dynamic Batcher            │ │    │  │
│  │  └──────────────────────┘        │  │  max_batch: 64 chunks       │ │    │  │
│  │                                  │  │  max_wait: 30ms             │ │    │  │
│  │                                  │  └─────────────────────────────┘ │    │  │
│  │                                  │                                   │    │  │
│  │                                  │  ┌──────────┐  ┌──────────────┐  │    │  │
│  │                                  │  │ NER Model │  │ Classifier   │  │    │  │
│  │                                  │  │ (BERT-NER)│  │ (doc type,   │  │    │  │
│  │                                  │  │          │  │  sentiment)  │  │    │  │
│  │                                  │  └──────────┘  └──────────────┘  │    │  │
│  │                                  │  Both models on same GPU         │    │  │
│  │                                  │  (Triton multi-model serving)    │    │  │
│  │                                  └───────────────────────────────────┘   │  │
│  │  Pods: 3-40 (GPU) | Mem: 16GB | VRAM: 24GB                               │  │
│  └──────────────────────────────────────┬──────────────────────────────────┘  │
│                                          │                                    │
│  ┌────────────────────────────────────────▼──────────────────────────────────┐  │
│  │  STAGE 5: Aggregation & Post-Processing (CPU workers)                     │  │
│  │                                                                            │  │
│  │  ┌─────────────────────────────────────────────────────────────────────┐  │  │
│  │  │  Aggregator                                                          │  │  │
│  │  │                                                                       │  │  │
│  │  │  1. Wait for ALL pages of this document to complete (Temporal tracks)│  │  │
│  │  │  2. Read all page-level results from S3                              │  │  │
│  │  │  3. Merge entities across pages, resolve cross-page references        │  │  │
│  │  │  4. Deduplicate entities (same entity mentioned on multiple pages)    │  │  │
│  │  │  5. Compute document-level confidence scores                          │  │  │
│  │  │  6. Apply post-processing rules (tenant-configurable)                 │  │  │
│  │  │  7. Emit final structured output → S3 + PostgreSQL                    │  │  │
│  │  │  8. Signal completion to orchestrator → triggers webhook              │  │  │
│  │  └─────────────────────────────────────────────────────────────────────┘  │  │
│  │  Pods: 5-80 | CPU: 2 cores | Mem: 4GB | Spot OK                           │  │
│  └───────────────────────────────────────────────────────────────────────────┘  │
│                                                                               │
│  ┌───────────────────────────────────────────────────────────────────────────┐ │
│  │  Supporting Services                                                       │ │
│  │                                                                            │ │
│  │  ┌────────────────┐  ┌────────────────┐  ┌──────────────────────────────┐ │ │
│  │  │  Model Registry│  │  Feature Store  │  │  Inference Metrics Collector │ │ │
│  │  │  (MLflow /     │  │  (optional —    │  │  (per-model accuracy, drift, │ │ │
│  │  │   custom)      │  │   for custom    │  │   latency, GPU utilization)  │ │ │
│  │  │                │  │   models)       │  │                              │ │ │
│  │  │  Versions,     │  │                 │  │  Feeds back to model         │ │ │
│  │  │  artifacts,    │  │                 │  │  retraining triggers         │ │ │
│  │  │  A/B routing   │  │                 │  │                              │ │ │
│  │  └────────────────┘  └────────────────┘  └──────────────────────────────┘ │ │
│  └───────────────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## B.3 Document Chunking Strategy (Solving the 2GB Memory Problem)

The core insight: **never load the entire document into memory at once**. Decompose into pages, process pages independently, reassemble.

### B.3.1 Streaming Preprocessing

```
Preprocessing Worker (CPU)

  1. S3 streaming download (never materializes full 2GB in memory):

     with s3.get_object(Bucket, Key).streaming_body() as stream:
         # Read in 10MB chunks
         for chunk in iter(lambda: stream.read(10*MB), b''):
             decoder.feed(chunk)  # Incremental PDF decoder

  2. Incremental page extraction:

     ┌───────────────────────────────────────────────────────────┐
     │  PDF Decoder (pikepdf / pdfium — streaming-capable)        │
     │                                                            │
     │  As each page's bytes arrive:                               │
     │    - Render page to PNG (3000×2000, ~5MB)                   │
     │    - Upload PNG to S3: s3://.../doc/pages/page_0001.png     │
     │    - Append to manifest                                     │
     │    - FREE page memory immediately (do not accumulate)       │
     │                                                            │
     │  Peak memory: 1-2 pages in flight = ~10-20MB               │
     │               + decoder state ~50MB                         │
     │               = ~70MB for a 2GB, 1000-page PDF              │
     └───────────────────────────────────────────────────────────┘

  3. Emit manifest to orchestrator:

     {
       "document_id": "doc_abc",
       "page_count": 847,
       "pages": [
         {"n": 1, "s3": "pages/page_0001.png", "has_text": false, "dims": [3000,2000]},
         {"n": 2, "s3": "pages/page_0002.png", "has_text": true, "text_s3": "pages/page_0002.txt"},
         ...
       ],
       "route": "ocr"  // or "fast" or "hybrid"
     }
```

### B.3.2 Route Classifier

Not all documents need the same processing. A text-native PDF (where text is embedded, not scanned) can skip OCR entirely.

```
Route decision logic (runs during preprocessing, per page):

  has_embedded_text = (len(extracted_text) > 100 chars per page)
  is_small = (page_count < 20 AND total_size < 10MB)

  if has_embedded_text AND is_small:
      route = "fast"        # Skip OCR, skip layout → direct to NLP
                            # Latency: <30s

  elif has_embedded_text:
      route = "hybrid"      # Skip OCR, run layout + NLP
                            # Latency: 1-15 min

  else:
      route = "ocr"         # Full pipeline
                            # Latency: 2-30 min

Expected distribution (based on typical document mix):
  fast:   ~40% of docs → no GPU needed at all for these
  hybrid: ~25% of docs → light GPU (layout only)
  ocr:    ~35% of docs → heavy GPU (OCR + layout + NLP)
```

**Impact on Bottleneck #1:** If 40% of documents bypass GPU entirely and 25% use light GPU, the effective GPU demand drops from 167 docs/sec to ~87 docs/sec equivalent. Combined with cross-document batching (§B.5), this closes the throughput gap.

### B.3.3 Page-Level Task Granularity

Pages, not documents, are the unit of work on queues. This has three critical benefits:

```
┌──────────────────────────────────────────────────────────────────┐
│               Page-Level vs Document-Level Tasking                │
│                                                                   │
│  Document-level (naïve):                                          │
│  ┌───────────────────────────────────────────────────────────┐   │
│  │  Doc A (1000 pages) ──────────────────────────────────────┤   │
│  │  Doc B (3 pages)    ──┤                                     │   │
│  │  Doc C (50 pages)   ────────┤                               │   │
│  │                                                             │   │
│  │  Worker 1 gets Doc A → busy for 30 minutes                  │   │
│  │  Worker 2 gets Doc B → done in 10s, then idle               │   │
│  │  Worker 3 gets Doc C → done in 2 min, then idle             │   │
│  │  → Poor load balance, workers sit idle                      │   │
│  └───────────────────────────────────────────────────────────┘   │
│                                                                   │
│  Page-level (this design):                                        │
│  ┌───────────────────────────────────────────────────────────┐   │
│  │  Queue: [A:p1, B:p1, C:p1, A:p2, B:p2, C:p2, A:p3, ...]    │   │
│  │                                                             │   │
│  │  Worker 1: A:p1, B:p2, C:p4, A:p5, ...  (pulls any page)   │   │
│  │  Worker 2: B:p1, C:p1, A:p3, C:p5, ...                     │   │
│  │  Worker 3: C:p2, A:p2, C:p3, A:p4, ...                     │   │
│  │                                                             │   │
│  │  → Perfect load balance                                     │   │
│  │  → Pages from same doc processed in parallel                │   │
│  │  → Large doc (1000 pages) finishes 1000× faster             │   │
│  │    (vs single-worker sequential)                            │   │
│  │  → Cross-document batching possible (see §B.5)              │   │
│  └───────────────────────────────────────────────────────────┘   │
│                                                                   │
│  Trade-off: Orchestrator must track per-page completion.          │
│  Temporal activity: "wait for all pages in {doc_id} to reach      │
│  stage N" before triggering stage N+1.                            │
└──────────────────────────────────────────────────────────────────┘
```

---

## B.4 Orchestration with Per-Page Checkpointing

### B.4.1 Temporal Workflow Structure

```
Temporal Workflow: DocumentProcessingWorkflow(document_id)

  Child activities:

  ┌─────────────────────────────────────────────────────────────────┐
  │  activity: preprocess_document(document_id)                      │
  │  output:   manifest {page_count, pages: [...], route}            │
  │  timeout:  10 min | retries: 3 | backoff: exp                    │
  └─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  activity: enqueue_page_tasks(manifest, stage="ocr")             │
  │  Fan-out: enqueue N page tasks to SQS (one per page)             │
  │  Returns immediately.                                             │
  └─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  activity: await_stage_completion(document_id, stage="ocr")      │
  │                                                                   │
  │  Polling loop (every 5s):                                        │
  │    completed = redis.scard("doc:{id}:ocr:done")                  │
  │    if completed == manifest.page_count:                           │
  │      return SUCCESS                                               │
  │    if any page in "doc:{id}:ocr:failed":                         │
  │      return PARTIAL_FAILURE(failed_pages=[...])                  │
  │                                                                   │
  │  timeout: 60 min (scales with page_count)                         │
  │                                                                   │
  │  Temporal records this as a single activity — workflow history    │
  │  stays compact even for 1000-page docs. The per-page state       │
  │  lives in Redis + S3, not in Temporal history.                    │
  └─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
  (repeat for stage="layout", stage="nlp")
                              │
                              ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  activity: aggregate_results(document_id, manifest)              │
  │  Reads all page outputs, merges, writes final result             │
  │  timeout: 5 min | retries: 3                                     │
  └─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  signal: emit completion event (→ webhook outbox)                │
  └─────────────────────────────────────────────────────────────────┘
```

**Why "await_stage_completion" as a single activity:** Temporal workflow history grows with every activity execution. A naïve design with one activity per page would create 1000+ history events for a 1000-page document — bloating storage and slowing replay. Instead, page-level completion is tracked externally (Redis set), and the workflow polls with a single long-running activity.

### B.4.2 Page Completion Tracking (Redis)

```
Per stage, per document:

  Key: doc:{doc_id}:{stage}:done
  Type: Set
  Members: page numbers that have completed this stage
  TTL: 48 hours (cleanup safety net)

  Key: doc:{doc_id}:{stage}:failed
  Type: Hash
  Fields: page_number → failure_reason
  TTL: 48 hours

Worker completion protocol:

  1. Process page
  2. Write output to S3 (s3://.../doc/{id}/pages/{n}/{stage}_output.json)
  3. SADD doc:{doc_id}:{stage}:done {page_num}   ◄── atomic
  4. Delete SQS message (acknowledge)

  If worker crashes between 2 and 3:
    - S3 output exists but Redis doesn't know
    - SQS message returns to queue after visibility timeout
    - Another worker picks it up
    - Re-processing is idempotent (S3 overwrite same output)
    - SADD is idempotent (adding existing member is no-op)

  If worker crashes between 3 and 4:
    - Redis knows page is done
    - SQS message returns to queue
    - Another worker picks it up
    - Worker checks SISMEMBER before processing → skips, deletes msg
```

### B.4.3 Partial Failure Handling

```
Scenario: Document has 1000 pages. 997 pages complete OCR.
          Pages 451, 622, 890 fail repeatedly (corrupted images).

Options:

┌───────────────────────────────────────────────────────────────────┐
│  Strategy 1: Fail entire document (strict)                          │
│  - After 3 retries per page, mark document as FAILED                │
│  - User receives webhook with status: "failed", details: pages[...]│
│  - Use case: Legal/compliance where partial is unacceptable          │
│                                                                     │
│  Strategy 2: Best-effort completion (permissive) — DEFAULT          │
│  - After 3 retries per page, mark page as SKIPPED                   │
│  - Continue to next stage with 997 pages                            │
│  - Final result includes: completed_pages: 997, skipped_pages: 3    │
│  - User receives webhook with status: "completed_with_warnings"      │
│  - Use case: Most document processing where 99.7% is good enough    │
│                                                                     │
│  Strategy 3: Threshold-based                                        │
│  - If skipped_pages / total_pages > 5% → fail document              │
│  - Else → best-effort completion                                     │
│                                                                     │
│  Strategy is configurable per-tenant (API setting).                 │
│  Default: Strategy 2 with 5% threshold (Strategy 3).                │
└───────────────────────────────────────────────────────────────────┘
```

---

## B.5 GPU Inference Serving: Dynamic Batching Architecture

This is the key to GPU efficiency. A single OCR inference on a page uses <5% of an A10G GPU's compute. Batching 32 pages into one forward pass uses ~90%.

### B.5.1 Triton Inference Server Topology

```
┌─────────────────────────────────────────────────────────────────────────┐
│                  GPU Node (g5.2xlarge — A10G, 24GB VRAM)                 │
│                                                                          │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  Triton Inference Server (one per GPU)                              │ │
│  │                                                                      │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  Model Repository (mounted from S3 via model-puller init    │   │ │
│  │  │  container)                                                  │   │ │
│  │  │                                                              │   │ │
│  │  │  ocr_model/       (~3GB VRAM)                                │   │ │
│  │  │  ├── 1/  (version)                                           │   │ │
│  │  │  │   ├── model.onnx                                          │   │ │
│  │  │  │   └── config.pbtxt  (batch config, input/output spec)     │   │ │
│  │  │  └── 2/  (newer version, side-by-side)                       │   │ │
│  │  │                                                              │   │ │
│  │  │  layout_model/    (~2GB VRAM)                                │   │ │
│  │  │  ner_model/       (~1.5GB VRAM)                              │   │ │
│  │  │  classifier/      (~0.5GB VRAM)                              │   │ │
│  │  │                                                              │   │ │
│  │  │  Total: ~7GB of 24GB — leaves 17GB for batch tensors         │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  │                                                                      │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  Dynamic Batching Scheduler (per model)                      │   │ │
│  │  │                                                              │   │ │
│  │  │  OCR model config:                                           │   │ │
│  │  │    max_batch_size: 32                                        │   │ │
│  │  │    dynamic_batching {                                        │   │ │
│  │  │      preferred_batch_size: [8, 16, 32]                       │   │ │
│  │  │      max_queue_delay_microseconds: 50000  # 50ms             │   │ │
│  │  │    }                                                         │   │ │
│  │  │                                                              │   │ │
│  │  │  Behavior: Requests arrive asynchronously. Scheduler waits   │   │ │
│  │  │  up to 50ms to collect up to 32 requests, then runs as one  │   │ │
│  │  │  batch. If 32 arrive before 50ms, run immediately.           │   │ │
│  │  │                                                              │   │ │
│  │  │  Batching is TRANSPARENT to client — client sends one        │   │ │
│  │  │  request, gets one response. Server handles batching.        │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  │                                                                      │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  Model Instance Groups                                       │   │ │
│  │  │                                                              │   │ │
│  │  │  OCR:        2 instances on GPU 0 (concurrent execution)     │   │ │
│  │  │  Layout:     1 instance on GPU 0                             │   │ │
│  │  │  NER:        1 instance on GPU 0                             │   │ │
│  │  │  Classifier: 1 instance on CPU (tiny model, offload)         │   │ │
│  │  │                                                              │   │ │
│  │  │  Multiple instances of OCR → while instance 1 is running,    │   │ │
│  │  │  instance 2's batch is being assembled. Hides scheduling     │   │ │
│  │  │  overhead, keeps GPU saturated.                              │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  │                                                                      │ │
│  │  gRPC endpoint: :8001 | HTTP: :8000 | Metrics: :8002               │ │
│  └────────────────────────────────────────────────────────────────────┘ │
│                                                                          │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  Page Worker (CPU sidecar — same pod as Triton)                     │ │
│  │                                                                      │ │
│  │  Loop:                                                               │ │
│  │    1. Poll SQS for page tasks (batch receive, up to 10 msgs)        │ │
│  │    2. For each: download page image from S3 (parallel)              │ │
│  │    3. Preprocess image (resize, normalize) — CPU work               │ │
│  │    4. Send inference request to local Triton (localhost:8001)       │ │
│  │       → Triton batches this with other pending requests             │ │
│  │    5. Receive result                                                 │ │
│  │    6. Upload result to S3                                            │ │
│  │    7. SADD doc:{id}:{stage}:done {page}                             │ │
│  │    8. Delete SQS message                                             │ │
│  │                                                                      │ │
│  │  Concurrency: 32 goroutines (matches max batch size)                │ │
│  │  → 32 pages in flight → keeps Triton batcher fed                    │ │
│  └────────────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────┘
```

### B.5.2 Why Co-Located Worker + Triton (Same Pod)

```
Alternative: Centralized Triton cluster behind load balancer, workers
             send requests over network.

Problem: Batching efficiency depends on request arrival rate at a
         SINGLE Triton instance. With a load balancer, requests scatter
         across N instances → each gets 1/N the arrival rate → batches
         rarely fill → GPU underutilized.

Solution: Co-locate worker + Triton. The worker pulls from SQS at a rate
          tuned to fill the local Triton's batch (32 concurrent requests).
          Triton always receives a full batch.

Diagram:

  CENTRALIZED (bad batching):
  ┌─────────┐    ┌────────┐    ┌──────────┐
  │ Worker A│───►│   LB   │───►│ Triton 1 │ receives 1 req → batch of 1
  └─────────┘    │        │    └──────────┘
  ┌─────────┐    │        │    ┌──────────┐
  │ Worker B│───►│        │───►│ Triton 2 │ receives 1 req → batch of 1
  └─────────┘    └────────┘    └──────────┘
                 (round-robin spreads requests, defeats batching)

  CO-LOCATED (good batching):
  ┌─────────────────────────┐    ┌─────────────────────────┐
  │  Pod 1                   │    │  Pod 2                   │
  │  ┌─────────┐ ┌────────┐ │    │  ┌─────────┐ ┌────────┐ │
  │  │ Worker  │→│ Triton │ │    │  │ Worker  │→│ Triton │ │
  │  │ 32 conc │ │        │ │    │  │ 32 conc │ │        │ │
  │  └─────────┘ └────────┘ │    │  └─────────┘ └────────┘ │
  │  (localhost, always     │    │  (localhost, always     │
  │   fills batch)          │    │   fills batch)          │
  └─────────────────────────┘    └─────────────────────────┘
```

### B.5.3 Throughput Math with Batching

```
OCR model characteristics (representative):
  Single-image inference: 120ms on A10G
  Batch-32 inference:     380ms on A10G (NOT 32 × 120ms = 3840ms!)
  → Batching speedup: 10.1× throughput per GPU

Per-GPU throughput:
  Without batching: 1000ms / 120ms = 8.3 pages/sec
  With batch-32:    32 pages / 380ms = 84 pages/sec
  Accounting for overhead (S3 I/O, preprocessing): ~60 pages/sec effective

Fleet sizing for target load:
  Peak: 167 docs/sec × 35% OCR-routed = 58 docs/sec need OCR
  Avg pages per doc: 50 → 2,900 pages/sec through OCR

  GPUs needed: 2,900 / 60 = ~48 GPUs at sustained peak

  With KEDA scaling (min 5, max 60):
  - Off-peak: 5 GPUs handle baseline
  - Peak: Scales to 48-50
  - Burst headroom: up to 60

Compare to naïve approach (§B.1.3):
  Naïve: ~15,000 GPUs
  This design: ~50 GPUs
  Improvement: 300× fewer GPUs via chunking + batching + tiered routing
```

---

## B.6 Model Management: Registry, Versioning, Rollout

### B.6.1 Model Registry

```
┌─────────────────────────────────────────────────────────────────────┐
│                      Model Registry (MLflow)                          │
│                                                                       │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │  Model: ocr-transformer                                       │    │
│  │  ┌──────────┬──────────┬──────────┬──────────┬──────────┐    │    │
│  │  │ Version  │ Stage    │ Accuracy │ Latency  │ Artifact │    │    │
│  │  ├──────────┼──────────┼──────────┼──────────┼──────────┤    │    │
│  │  │    12    │ Archived │  94.2%   │  118ms   │ s3://... │    │    │
│  │  │    13    │ Prod     │  95.1%   │  120ms   │ s3://... │    │    │
│  │  │    14    │ Staging  │  95.8%   │  115ms   │ s3://... │    │    │
│  │  │    15    │ Canary   │  96.0%   │  125ms   │ s3://... │    │    │
│  │  └──────────┴──────────┴──────────┴──────────┴──────────┘    │    │
│  │                                                               │    │
│  │  Stage transitions:                                            │    │
│  │  None → Staging → Canary (5% traffic) → Production → Archived │    │
│  │                                                               │    │
│  │  Promotion gates:                                              │    │
│  │  - Staging → Canary: Manual approval + offline eval >= baseline│    │
│  │  - Canary → Prod:   Online accuracy >= prod AND               │    │
│  │                      p99 latency <= 1.1× prod AND              │    │
│  │                      no error spike for 48 hours               │    │
│  │  - Automated rollback if canary accuracy drops > 2% vs prod   │    │
│  └──────────────────────────────────────────────────────────────┘    │
│                                                                       │
│  Artifact storage: S3 (model weights, ONNX files, config)            │
│  Metadata storage: PostgreSQL (versions, metrics, lineage)           │
│                                                                       │
│  Integration with Triton:                                             │
│  - Model registry webhook on stage change → triggers model-puller     │
│    to download new version to Triton model repository directory       │
│  - Triton polls repository (POLL mode, 30s interval)                  │
│  - Triton loads new version alongside old (both serve simultaneously) │
│  - Traffic split controlled at worker level (see §B.6.2)              │
└─────────────────────────────────────────────────────────────────────┘
```

### B.6.2 Canary Rollout (A/B Routing)

```
Worker routing logic:

  model_version = route_model(document_id, model_name)

  def route_model(doc_id, model_name):
      routing = redis.hgetall(f"model:routing:{model_name}")
      # { "prod": "13", "canary": "15", "canary_percent": "5" }

      # Deterministic hash → consistent routing per document
      # (same doc always goes to same model — reproducible results)
      hash_val = murmur3(doc_id) % 100

      if hash_val < int(routing["canary_percent"]):
          return routing["canary"]
      return routing["prod"]

  # Inference request to Triton includes version:
  triton_client.infer(model_name="ocr-transformer",
                      model_version=model_version,
                      inputs=...)
```

**Why deterministic hash on `document_id`:**
- Same document always routes to same model version → results are reproducible
- If user reports an issue with doc_abc, we know exactly which model processed it
- Canary percentage changes don't flip existing documents mid-processing
- Aggregation stage knows which model was used (stored in per-page output)

### B.6.3 Shadow Mode (Pre-Canary)

Before risking real traffic, run the new model in parallel with prod on a sample — compare outputs offline.

```
┌──────────────────────────────────────────────────────────────────┐
│                       Shadow Mode                                  │
│                                                                   │
│  For 1% of pages (sampled):                                       │
│                                                                   │
│  ┌─────────────┐       ┌─────────────────┐                        │
│  │  Page Input │──────►│  Prod Model     │──► Prod Output         │
│  │             │       │  (version 13)   │    (used for result)   │
│  │             │       └─────────────────┘                        │
│  │             │                                                   │
│  │             │       ┌─────────────────┐                        │
│  │             │──────►│  Shadow Model   │──► Shadow Output       │
│  │             │       │  (version 15)   │    (logged only,       │
│  └─────────────┘       └─────────────────┘     not returned)      │
│                                                                   │
│  Comparison job (nightly):                                        │
│  - Pull prod + shadow outputs for same pages                      │
│  - Compute: agreement_rate, entity_overlap, confidence_delta       │
│  - Dashboard: "Shadow v15 agrees with prod v13 on 98.2% of pages" │
│  - If agreement > 95% → safe to promote to canary                 │
│  - If agreement < 90% → investigate before any rollout            │
│                                                                   │
│  Cost: +1% inference compute (negligible)                          │
│  Benefit: Catch regressions BEFORE any user sees them             │
└──────────────────────────────────────────────────────────────────┘
```

### B.6.4 Model Rollback

```
Rollback procedure (< 5 minutes):

1. Operator: mlflow transition-stage ocr-transformer v13 Production
   (or automated trigger: canary accuracy alert)

2. Model registry webhook → updates Redis routing:
   HSET model:routing:ocr-transformer canary_percent 0

3. All workers immediately route 100% to v13 (next page they process)

4. v15 remains loaded in Triton (still in model repository)
   → can re-enable canary later without re-download

5. Triton config: keep last 3 versions loaded
   → rollback to any of last 3 is instant (no model load)
   → rollback to older: ~90s (download + load into VRAM)

In-flight documents during rollback:
- Documents partially processed with v15: finish with v15 (consistency)
  via the deterministic hash — their doc_id still routes to v15
  because canary_percent was 5 when THEY started.
  → Store routing decision at doc ingestion time, not per-page.

Correction: Routing is frozen at document ingestion.
  orchestrator: HSET doc:{id}:routing ocr_version 15  (at start)
  workers:      version = HGET doc:{id}:routing ocr_version
  → Rollback affects NEW documents only. In-flight docs finish with
    their original assignment. Clean rollback semantics.
```

---

## B.7 Reliability Patterns

### B.7.1 GPU Worker Failure Recovery

```
Failure scenarios and recovery:

┌─────────────────────────────────────────────────────────────────────┐
│  Scenario 1: Pod crashes mid-inference                               │
│  - SQS message not deleted → returns to queue after visibility       │
│    timeout (5 min for OCR stage)                                     │
│  - Another worker picks up same page task                            │
│  - Redis SISMEMBER check: page not in :done set → process it         │
│  - Idempotent: S3 output overwritten, SADD is no-op if already done  │
│  RECOVERY: Automatic, ~5 min delay for that one page                 │
│─────────────────────────────────────────────────────────────────────│
│  Scenario 2: Spot instance reclaimed (2-min warning)                 │
│  - Node termination handler receives SIGTERM                         │
│  - Worker: stop pulling new tasks, finish in-flight (up to 90s)      │
│  - If not finished in 90s: abandon, SQS visibility timeout handles   │
│  - Pod reschedules on another node (Karpenter provisions if needed)  │
│  RECOVERY: 2-5 min for affected in-flight pages                      │
│─────────────────────────────────────────────────────────────────────│
│  Scenario 3: GPU hardware failure (OOM, CUDA error, driver crash)   │
│  - Triton healthcheck fails → K8s liveness probe kills pod           │
│  - Pod reschedules                                                    │
│  - If node-level issue: K8s node-problem-detector cordons node       │
│  RECOVERY: 2-5 min pod restart + model reload                        │
│─────────────────────────────────────────────────────────────────────│
│  Scenario 4: Model file corrupted in S3                               │
│  - Triton fails to load model at startup → readiness probe fails     │
│  - Pod never becomes Ready, never receives traffic                   │
│  - Alert: >3 pods failing readiness for same model → ops paged        │
│  - Mitigation: Model artifacts have checksums; puller verifies        │
│  RECOVERY: Manual (re-upload model or rollback to prev version)      │
│─────────────────────────────────────────────────────────────────────│
│  Scenario 5: S3 slow/unavailable (can't download pages)               │
│  - Worker retries S3 download with exponential backoff (3 attempts)  │
│  - If all fail: leave SQS message undeleted, move to next message    │
│  - Circuit breaker on S3 client: after 10 consecutive failures,      │
│    worker pauses polling for 60s (avoid burning CPU on retries)      │
│  RECOVERY: Automatic when S3 recovers                                │
└─────────────────────────────────────────────────────────────────────┘
```

### B.7.2 Inference Fallback Chain

```
┌─────────────────────────────────────────────────────────────────────┐
│              Model Inference Fallback                                │
│                                                                      │
│  Primary: Triton GPU inference (current prod model)                  │
│     │                                                                │
│     │ Failure (Triton unhealthy, GPU error, model error)             │
│     ▼                                                                │
│  Fallback 1: Triton GPU inference (previous prod model — kept warm)  │
│     │                                                                │
│     │ Failure (both versions broken, Triton itself down)             │
│     ▼                                                                │
│  Fallback 2: CPU inference (quantized int8 model, slower)            │
│     - Separate small pool of CPU-only inference pods (min 2)         │
│     - 10-20× slower than GPU but keeps pipeline moving               │
│     - Used ONLY when all GPU capacity is exhausted or broken          │
│     │                                                                │
│     │ Failure (total inference outage)                                │
│     ▼                                                                │
│  Terminal: Enqueue for retry (SQS delay queue, 5 min)                │
│  - After 3 terminal retries → mark page as SKIPPED                    │
│  - Document completes with partial results (§B.4.3)                   │
│                                                                      │
│  Fallback selection is per-request, not per-worker:                   │
│  - Circuit breaker tracks primary health                             │
│  - When primary circuit open → route to fallback 1                   │
│  - Fallback 2 (CPU) only engaged when fallback 1 circuit also open   │
│  - Metrics tag which path was used → visibility into degradation     │
└─────────────────────────────────────────────────────────────────────┘
```

### B.7.3 Aggregation Stage Reliability

The aggregator is special: it must wait for ALL pages before running, and a crash loses no progress (all inputs are in S3).

```
Aggregator idempotency:

  activity: aggregate_results(doc_id, manifest)

  1. Check: does s3://.../doc/{id}/final_result.json exist?
     YES → return existing result (full idempotency)
     NO  → proceed

  2. Read all page outputs from S3 (parallel, 50 at a time)

  3. Merge → final result

  4. Write final result to S3 + PostgreSQL (transaction)

  5. Return

  Crash at any point between 1-4: Safe to retry from scratch.
  S3 reads are idempotent. Final write is overwrite.
  Crash after 4 but before Temporal records completion:
  Next retry sees final_result.json exists → returns immediately.
```

---

## B.8 GPU Autoscaling & Cost Optimization

### B.8.1 Multi-Signal Autoscaling

```
┌─────────────────────────────────────────────────────────────────────┐
│                  GPU Worker Autoscaling                              │
│                                                                      │
│  Signal 1: Queue depth (KEDA)                                        │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Trigger: SQS queue depth per stage                           │   │
│  │  OCR queue:   target 50 msgs/replica → scale to depth/50      │   │
│  │  NLP queue:   target 100 msgs/replica                         │   │
│  │                                                               │   │
│  │  Problem: Queue depth reacts to DEMAND. By the time queue     │   │
│  │  is deep, we're already behind. Need to predict.              │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  Signal 2: Upstream ingestion rate (predictive)                       │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Preprocessing stage emits: pages_enqueued_per_sec metric     │   │
│  │  This is a LEADING indicator — pages are enqueued to OCR      │   │
│  │  queue BEFORE OCR workers see them.                           │   │
│  │                                                               │   │
│  │  Custom KEDA scaler:                                          │   │
│  │    desired_replicas = ingestion_rate / per_pod_throughput     │   │
│  │                     = pages_per_sec / 60                      │   │
│  │                                                               │   │
│  │  Reacts 30-60s faster than queue-depth alone.                │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  Signal 3: GPU utilization (efficiency check)                         │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  If GPU util < 40% AND queue depth low → scale DOWN           │   │
│  │  If GPU util > 90% AND queue growing → scale UP (hard)        │   │
│  │                                                               │   │
│  │  NOT used as primary signal (lagging indicator).              │   │
│  │  Used as sanity check: "we scaled up but GPUs are idle"       │   │
│  │  → indicates bottleneck elsewhere (S3 download, preprocessing)│   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  Combined: max(queue_depth_replicas, ingestion_replicas)              │
│  Bounds:   min=5, max=60 (OCR) | min=3, max=40 (NLP)                 │
│  Cooldown: scale-up 30s | scale-down 300s (prevent flapping)         │
└─────────────────────────────────────────────────────────────────────┘
```

### B.8.2 Node Provisioning (Karpenter over Cluster Autoscaler)

```
Why Karpenter:
  Cluster Autoscaler: Works with pre-defined node groups. Scale-up
                      takes 2-5 minutes (launch EC2, join cluster,
                      pull images, schedule pods).
  Karpenter:          Launches right-sized nodes on demand. No
                      pre-defined groups. Bin-packs pods efficiently.
                      Scale-up in ~60-90 seconds.

Karpenter NodePool for GPU workers:

  apiVersion: karpenter.sh/v1beta1
  kind: NodePool
  metadata:
    name: gpu-inference
  spec:
    template:
      spec:
        requirements:
          - key: karpenter.sh/capacity-type
            operator: In
            values: ["spot", "on-demand"]
          - key: node.kubernetes.io/instance-type
            operator: In
            values: ["g5.xlarge", "g5.2xlarge", "g4dn.xlarge"]
          - key: kubernetes.io/arch
            operator: In
            values: ["amd64"]
        taints:
          - key: nvidia.com/gpu
            effect: NoSchedule   # Only GPU workloads on these nodes
    limits:
      cpu: 1000
      nvidia.com/gpu: 60   # Fleet cap
    disruption:
      consolidationPolicy: WhenUnderutilized
      expireAfter: 720h    # Rotate nodes every 30 days (fresh AMI)
```

### B.8.3 Spot + On-Demand Mix

```
┌─────────────────────────────────────────────────────────────────────┐
│              GPU Capacity Strategy                                    │
│                                                                       │
│  Tier 1: Baseline (on-demand, reserved)                               │
│  ┌───────────────────────────────────────────────────────────────┐   │
│  │  5 GPU nodes, on-demand, 1-year reserved instances            │   │
│  │  - Always available, no interruption risk                      │   │
│  │  - Handles off-peak load entirely                             │   │
│  │  - Reserved pricing: ~40% discount vs on-demand               │   │
│  └───────────────────────────────────────────────────────────────┘   │
│                                                                       │
│  Tier 2: Burst (spot)                                                 │
│  ┌───────────────────────────────────────────────────────────────┐   │
│  │  0-55 GPU nodes, spot instances                                │   │
│  │  - Scales up during peak                                       │   │
│  │  - Spot pricing: ~70% discount vs on-demand                    │   │
│  │  - Interruption-tolerant (page-level tasks, SQS durability)    │   │
│  │  - Diversified across instance types (g5.xlarge, g5.2xlarge,  │   │
│  │    g4dn.xlarge) → reduces spot interruption correlation        │   │
│  └───────────────────────────────────────────────────────────────┘   │
│                                                                       │
│  Tier 3: Spot fallback (on-demand burst)                              │
│  ┌───────────────────────────────────────────────────────────────┐   │
│  │  If spot capacity unavailable (AWS capacity shortage):         │   │
│  │  - Karpenter falls back to on-demand for the same instance     │   │
│  │    types (capacity-type: [spot, on-demand] — tries spot first) │   │
│  │  - Alert ops: "spot unavailable, running on-demand, cost +3×"  │   │
│  │  - Acceptable for short periods; investigate if sustained      │   │
│  └───────────────────────────────────────────────────────────────┘   │
│                                                                       │
│  Spot interruption handling:                                          │
│  - 2-minute warning → node termination handler drains pod gracefully  │
│  - Worker stops pulling new tasks, finishes in-flight (best effort)   │
│  - Unfinished tasks return to queue (visibility timeout)              │
│  - Karpenter provisions replacement node in parallel                  │
│  - Net impact: ~2-5 min processing delay for affected pages, no loss  │
└─────────────────────────────────────────────────────────────────────┘
```

### B.8.4 Model Optimization for Cost

| Technique | Throughput gain | Accuracy impact | When to use |
|---|---|---|---|
| **ONNX conversion** | 1.5-2× | None | Always (free speedup from graph optimization) |
| **TensorRT compilation** | 2-4× | None (fp32) to <0.5% (fp16) | Always for NVIDIA GPUs; fp16 for throughput-critical models |
| **INT8 quantization** | 3-5× | 0.5-2% accuracy drop | Use for classifier, consider for OCR if accuracy acceptable |
| **Model distillation** | 5-10× (smaller model) | 1-3% accuracy drop | For high-volume, accuracy-tolerant stages |
| **Batch size tuning** | Up to 10× (vs batch-1) | None | Already designed in (§B.5) |
| **Multi-model GPU sharing** | +30-50% utilization | None | Already designed in — Triton serves all models on one GPU |

**Applied optimization stack:**

```
Original model (PyTorch, fp32, batch-1):   8 pages/sec/GPU
→ ONNX export:                            12 pages/sec/GPU  (+50%)
→ TensorRT fp16:                           35 pages/sec/GPU  (+190%)
→ Dynamic batching (batch-32):             84 pages/sec/GPU  (+140%)
→ Effective (with I/O overhead):           60 pages/sec/GPU

Total speedup vs naïve: 7.5× per GPU
Combined with tiered routing (40% skip GPU): effective 12× system-wide
```

---

## B.9 Observability

### B.9.1 Metrics

| Metric | Type | Labels | Alert |
|---|---|---|---|
| `ml_pages_processed_total` | Counter | `stage, model, version, route` | — |
| `ml_page_latency_seconds` | Histogram | `stage, model` | p99 > 5s (OCR), > 2s (NLP) |
| `ml_page_errors_total` | Counter | `stage, error_class` | rate > 1% → warn |
| `ml_gpu_utilization` | Gauge | `node, gpu_id` | < 40% (under-used) or > 95% (saturated) |
| `ml_gpu_memory_used_bytes` | Gauge | `node, gpu_id` | > 90% → warn (OOM risk) |
| `ml_triton_queue_depth` | Gauge | `model, version` | > 100 → scale up signal |
| `ml_triton_batch_size` | Histogram | `model` | avg < 8 → batching inefficient |
| `ml_model_accuracy` | Gauge | `model, version` | drop > 2% vs baseline → page |
| `ml_document_stage_duration_seconds` | Histogram | `stage, route` | — |
| `ml_document_e2e_latency_seconds` | Histogram | `route` | p95 > SLO → page |
| `ml_pages_skipped_total` | Counter | `stage, reason` | rate > 5% → warn |
| `ml_spot_interruptions_total` | Counter | `instance_type` | > 10/hour → warn |

### B.9.2 Per-Document Trace

```
Distributed trace (Jaeger/OpenTelemetry) — one trace per document:

Root span: document_processing [doc_id=abc, tenant=xyz, route=ocr]
├─ preprocess [duration=8.2s]
│  ├─ s3_download [5.1s]
│  ├─ decode [2.8s, pages=247]
│  └─ route_classify [0.3s, route=ocr]
├─ ocr_stage [duration=42.5s]  ◄── Parent span waits for all child pages
│  ├─ page_001 [1.8s, model_v=13, batch_size=28, gpu=node-7-gpu-0]
│  ├─ page_002 [1.7s, model_v=13, batch_size=31, gpu=node-7-gpu-0]
│  ├─ ... (247 pages, many in parallel)
│  └─ page_247 [2.1s, model_v=13, batch_size=19, gpu=node-12-gpu-0]
├─ layout_stage [duration=12.3s]
├─ nlp_stage [duration=18.7s]
└─ aggregate [duration=3.1s]
   ├─ fetch_page_outputs [1.8s, parallel=50]
   ├─ merge_entities [0.9s, entities=412, deduped=287]
   └─ write_result [0.4s]

Total: 84.8s for 247-page document
```

### B.9.3 Model Drift Detection

```
Continuous accuracy monitoring:

1. Sampling: 1% of processed pages tagged for human review
   (stratified: sample across document types, tenants)

2. Labeling queue: Reviewers see page + model output + input
   Label: correct / incorrect / partial

3. Rolling accuracy metric:
   accuracy_7d = correct / total  (over last 7 days of labels)

4. Drift alert:
   if accuracy_7d < baseline_accuracy - 2%:
       alert("Model drift detected: {model} v{version}")
       → Trigger retraining pipeline
       → Consider rollback to previous version

5. Input distribution monitoring:
   Track: avg page dimensions, text density, language distribution
   Alert if distribution shifts > 2σ from training data
   (indicates model being used on out-of-distribution inputs)
```

---

## B.10 Failure Modes & Mitigations

| Failure | Detection | Blast radius | Mitigation |
|---|---|---|---|
| **Single GPU node failure** | K8s node NotReady | Pages on that node (in-flight) | SQS visibility timeout → pages requeued. Karpenter provisions replacement. ~5 min delay for affected pages. |
| **All spot GPUs reclaimed simultaneously** | Spot interruption warnings | All burst capacity | On-demand baseline (5 nodes) continues processing at reduced rate. Karpenter requests on-demand fallback. Queue grows temporarily. |
| **Triton crash (segfault, CUDA error)** | Liveness probe | That pod | Pod restarts (~90s model reload). Other pods absorb load. Page-worker sidecar stops sending to local Triton during restart. |
| **Model loading fails (corrupted weights)** | Readiness probe never passes | That pod (never serves) | Model-puller verifies checksum. If checksum mismatch: alert, don't start Triton. Rollback to previous version. |
| **S3 unavailable** | S3 client errors | All page downloads fail | Circuit breaker pauses polling for 60s. Exponential backoff. Pages remain queued. No data loss. |
| **Redis unavailable (page tracking)** | Redis connection errors | Can't track page completion | **Fail-open:** Workers process pages anyway (S3 output still written). Orchestrator `await_stage_completion` falls back to scanning S3 for output files. Slower but correct. |
| **OOM on large page (8K image)** | Pod OOMKilled | That page + pod restart | Preprocessor resizes images to max 4000px before enqueueing. Triton memory limits set below OOM threshold. If still OOM: page marked SKIPPED after 3 retries. |
| **Aggregator can't fit all page outputs in memory** (1000-page doc) | OOM | That document | Streaming merge: read page outputs in batches of 50, incrementally merge, never hold all in memory. |
| **Temporal workflow history too large** | Temporal warnings | That workflow | Page tracking externalized to Redis (not Temporal history). Workflow has fixed-size history regardless of page count. |
| **Model produces garbage output** (silent failure) | Drift detection (§B.9.3) + downstream consumer reports | Affected documents | Human review sampling catches within 24-48h. Rollback to previous version. Affected documents identifiable via version tag in output → reprocess. |

---

## B.11 Cost Estimate (ML Subsystem)

```
┌──────────────────────────────────────────────────────────────────────┐
│                    ML Subsystem Monthly Cost (USD)                    │
│                                                                       │
│  Component                       │ Spec              │ Monthly        │
│  ───────────────────────────────┼───────────────────┼──────────────  │
│  GPU baseline (reserved)         │ 5× g5.2xlarge RI  │   $2,200       │
│  GPU burst (spot, avg 20 nodes)  │ 20× g5.2xlarge    │   $4,400       │
│                                   │ spot @ $0.30/hr   │                │
│  CPU preprocessing workers        │ 30× m6i.large     │   $1,950       │
│  CPU aggregation workers          │ 20× m6i.large     │   $1,300       │
│  CPU inference fallback pool      │ 2× c6i.2xlarge    │     $420       │
│  Model storage (S3)               │ ~50GB models       │       $2       │
│  Page intermediate storage (S3)   │ ~10TB hot,         │     $250       │
│                                   │  7-day lifecycle   │                │
│  Triton container images (ECR)    │ ~20GB              │       $2       │
│  MLflow (EC2 + RDS)               │ t3.large + small   │     $180       │
│                                   │  PostgreSQL        │                │
│  Data transfer (S3 → GPU nodes)   │ ~100TB/month       │   $1,000       │
│                                   │ (within region)    │                │
│  ───────────────────────────────┼───────────────────┼──────────────  │
│  Subtotal                        │                    │  $11,704       │
│  Reserved discount applied        │ (baseline only)    │     -$880      │
│  ───────────────────────────────┼───────────────────┼──────────────  │
│  TOTAL                           │                    │  ~$10,800      │
│                                                                       │
│  Cost per processed document: $10,800 / (10K docs/min × 60 × 24 × 30  │
│                              × avg 30% utilization)                   │
│                            = $10,800 / ~130M docs = ~$0.00008/doc     │
│                            = ~$0.008 per 100 documents                 │
│                                                                       │
│  vs. naïve approach (§B.1.3): ~$10.8M/month                            │
│  Savings: 1000× via chunking + batching + tiered routing + spot       │
└──────────────────────────────────────────────────────────────────────┘

Cost distribution:
  GPU compute     ████████████████████████  61%
  CPU workers     ██████████████            33%
  Storage+network ██                         5%
  MLOps infra     ▌                          1%
```

---

## B.12 Key Design Decisions & Trade-offs

| Decision | Chosen | Alternative | Rationale |
|---|---|---|---|
| **Processing granularity** | Page-level tasks | Document-level tasks | Enables parallelism within a doc, cross-doc batching, perfect load balance, and partial failure tolerance. Trade-off: orchestrator complexity. |
| **GPU serving** | Triton Inference Server (co-located with worker) | TorchServe / centralized inference cluster | Triton dynamic batching is production-proven. Co-location ensures batches fill. Centralized serving defeats batching via load-balancer scatter. |
| **Batching** | Server-side dynamic batching (Triton) | Client-side batching (worker assembles batch) | Server-side is transparent and adaptive — batch size adjusts to load automatically. Client-side requires worker to hold N pages before sending, adding latency when load is low. |
| **Model hosting** | All models on every GPU (multi-model serving) | Dedicated GPU fleet per model | Fewer total GPUs (better bin-packing). Models share VRAM headroom. Trade-off: larger models might not co-fit — monitor VRAM. |
| **Tiered routing** | Fast / Hybrid / OCR paths based on content | One path for all | 40% of docs skip GPU entirely → direct throughput + cost win. Trade-off: route classifier can mis-route (text-native PDF with embedded images) — conservative classifier prefers OCR path when uncertain. |
| **Spot instances** | 80% spot, 20% reserved on-demand | 100% on-demand | Page-level tasking makes spot-safe (interruption loses one page, not one document). 70% cost savings. Reserved baseline guarantees minimum capacity. |
| **Page completion tracking** | Redis sets (external to Temporal) | Temporal activity per page | Keeps Temporal workflow history small (constant size regardless of page count). Redis is fast and SADD is idempotent. Trade-off: additional failure mode (Redis down) — mitigated with S3 fallback scan. |
| **Model version routing** | Deterministic hash on document_id, frozen at ingestion | Random per-request, or per-page routing | Reproducibility — same doc always gets same model. Rollback semantics are clean (affects new docs only). Debugging is tractable. |
| **Intermediate storage** | S3 (page images, per-stage outputs) | Shared filesystem (EFS) / local disk | S3 is durable and decouples stages (any worker can pick up any page). Local disk loses data on pod restart. EFS is slower and more expensive at this volume. |
| **Aggregation** | Fan-in after all pages complete | Streaming aggregation as pages finish | Batch fan-in is simpler and allows cross-page entity deduplication. Streaming would give earlier partial results but complicates the final merge. |
| **Fallback chain** | GPU prev-version → CPU quantized → retry queue | Fail fast on GPU error | Keeps pipeline moving during degradation. CPU fallback is slow but prevents complete stall. Metrics tag fallback usage for visibility. |

---

## B.13 Summary

The ML pipeline transforms the GPU throughput bottleneck (naïve: 15,000 GPUs needed) into a tractable fleet (~50 GPUs at peak) through four compounding techniques:

| Technique | Mechanism | Throughput multiplier |
|---|---|---|
| **Page-level chunking** | Decompose docs into pages, process independently, reassemble | Enables all other optimizations. Memory safety for 2GB docs. |
| **Tiered routing** | Fast path (skip GPU), hybrid, full OCR — classified at preprocessing | ~2× (40% of docs skip GPU entirely) |
| **Dynamic batching** | Triton batches pages from multiple docs into single GPU forward pass | ~10× per GPU |
| **Model optimization** | ONNX → TensorRT fp16 | ~4× per GPU |
| **Combined** | | **~300× vs naïve** |

**Reliability properties:**

| Property | Mechanism |
|---|---|
| **No data loss on worker crash** | SQS durability + visibility timeout → page requeued. Idempotent processing (S3 overwrite, Redis SADD). |
| **Graceful spot interruption** | 2-min warning → drain in-flight → remainder requeued. Reserved baseline absorbs. |
| **Model rollback < 5 min** | Last 3 versions kept warm in Triton. Routing switch is a Redis write. New docs immediately use rolled-back version; in-flight docs finish with their frozen assignment. |
| **Partial failure tolerance** | Per-page retry (3×) → skip page → document completes with warnings. Configurable threshold (fail doc if >5% pages skipped). |
| **Degraded-mode operation** | CPU inference fallback pool keeps pipeline moving (slowly) during total GPU outage. |

**Cost:** ~$10,800/month at 100K concurrent users — dominated by GPU compute (61%). Per-document cost ~$0.00008.

---

# Appendix C: Document Integrity & Malicious File Protection Subsystem

This appendix is a standalone deep-dive into **Stage 1 (Validation)** of the processing pipeline. It expands Section 3.3 and Section 5.4 into a detailed defense-in-depth architecture for protecting the platform against corrupted, malicious, and malformed uploads. The design assumes an adversarial environment: untrusted users uploading untrusted files up to 2GB into a multi-tenant pipeline.

---

## C.1 Problem Statement & Threat Model

### C.1.1 What We Are Protecting Against

| Category | Threat | Example | Consequence if Unhandled |
|---|---|---|---|
| **Transport corruption** | Bit flips during upload, truncated multipart part, premature connection close | A 2GB PDF arrives with a corrupted page dictionary at byte offset 1.3GB | Pipeline crash deep in ML stage (OCR library segfault), GPU memory corruption, wasted compute |
| **Structural malformation** | File claims to be PDF but internal structure is invalid | `%PDF-1.7` header but garbage cross-reference table | Parser exception, poison message loop, DLQ accumulation |
| **Format masquerade** | Extension and declared Content-Type mismatch actual content | `.pdf` extension, `application/pdf` header, but file is actually an ELF executable | Parser selects wrong code path, potential RCE if library has extension-based dispatch bugs |
| **Malware payload** | Embedded executable, macro, script, or exploit in an otherwise valid document | PDF with JavaScript action that exploits a reader vulnerability; DOCX with VBA macro | Downstream system compromise if the file is ever opened outside our sandboxed pipeline; reputational/legal damage if we re-serve a malicious file to the customer |
| **Decompression bomb** | Small upload expands to terabytes when decompressed | 42KB zip containing nested zips → 4.5PB decompressed; PNG with IDAT chunks referencing huge dimensions | Worker OOM, disk exhaustion, denial of service for the entire worker node |
| **Parser exploitation** | Crafted file that exploits a CVE in the parsing library | TIFF with malformed IFD triggering integer overflow in libtiff (CVE-class); XML with XXE expansion | Remote code execution, container escape, data exfiltration |
| **Resource exhaustion** | Pathological document that is technically valid but unprocessable | 2GB PDF with 10 million 1×1 pixel pages; PDF with infinitely recursive page tree references | Infinite loop, worker hang until timeout, throughput collapse |
| **Polyglot files** | Single file that is simultaneously valid as multiple formats | File that is valid PDF *and* valid ZIP *and* valid HTML (GIFAR-style) | Security scanners may clear the benign interpretation while a downstream tool processes the malicious one |

### C.1.2 Threat Actors

| Actor | Capability | Motivation |
|---|---|---|
| **Accidental user** | Uploads genuinely corrupted file (network glitch, disk corruption on their end) | None — wants their file processed, doesn't know it's broken |
| **Tenant-boundary attacker** | Free-tier account, uploads crafted files | Wants to escalate privileges, access other tenants' data, or crash the service |
| **Supply-chain attacker** | Compromises a legitimate customer's integration | Uses their upload credentials to inject malware that we might re-distribute |
| **Resource abuser** | Free-tier account, automated uploads | Wants free compute (hash mining payloads in document macros), or wants to DoS competitors on the same platform |

### C.1.3 Design Principles

```
┌──────────────────────────────────────────────────────────────────┐
│               Document Validation Design Principles                │
│                                                                    │
│  1. DEFENSE IN DEPTH                                               │
│     No single check is sufficient. Every layer assumes the          │
│     previous layer may have been bypassed or may have a bug.        │
│                                                                    │
│  2. FAIL CLOSED                                                    │
│     If any validation check cannot complete (scanner timeout,       │
│     sandbox crash), the document is REJECTED, not ACCEPTED.         │
│     Availability of validation > availability of processing.        │
│                                                                    │
│  3. NEVER TRUST THE DECLARED TYPE                                  │
│     Ignore file extension. Ignore Content-Type header. Ignore       │
│     user-provided MIME type. Detect type from file bytes only.      │
│                                                                    │
│  4. STREAMING FIRST                                                │
│     A 2GB file must never be loaded into memory in its entirety     │
│     during validation. All checks operate on bounded-size chunks.   │
│                                                                    │
│  5. SANDBOX EVERYTHING THAT PARSES                                 │
│     Any code path that interprets file structure (not just raw      │
│     bytes) runs in an isolated process with hard resource limits.   │
│                                                                    │
│  6. QUARANTINE BEFORE TRUST                                        │
│     Uploaded files land in a quarantine bucket with zero access     │
│     from production systems. Only validated files are copied to     │
│     the trusted zone.                                               │
│                                                                    │
│  7. LOG EVERY REJECTION IN DETAIL                                  │
│     Rejections are signals. A spike in "malware detected" may       │
│     indicate an active attack. A spike in "corrupted" may indicate  │
│     a client SDK bug. Both need operator visibility.                │
└──────────────────────────────────────────────────────────────────┘
```

---

## C.2 High-Level Validation Pipeline Architecture

```
┌────────────────────────────────────────────────────────────────────────────────┐
│                     Document Validation Subsystem                               │
│                                                                                │
│  ┌──────────────┐                                                              │
│  │ S3 Quarantine│◄────── Client multipart upload (presigned URL)                │
│  │ Bucket        │       Zero production access. Isolated IAM. No cross-        │
│  │ (UNTRUSTED)   │       bucket replication. 7-day auto-delete.                 │
│  └──────┬───────┘                                                              │
│         │ S3 event → SQS                                                        │
│         ▼                                                                      │
│  ┌──────────────────────────────────────────────────────────────────────────┐ │
│  │                 Validation Gate Pipeline (Sequential)                     │ │
│  │                                                                            │ │
│  │   ┌─────────────────────────────────────────────────────────────────┐     │ │
│  │   │  GATE 0: Integrity Verification (Fast, No Parse)                │     │ │
│  │   │  ────────────────────────────────────────────                   │     │ │
│  │   │  • Verify size matches declared (S3 HEAD object)                │     │ │
│  │   │  • Verify SHA-256 checksum matches declared (S3 Object Checksum)│     │ │
│  │   │  • Verify multipart parts complete (no missing parts)           │     │ │
│  │   │  • Streaming read: first 8KB + last 8KB → magic byte detection  │     │ │
│  │   │                                                                 │     │ │
│  │   │  REJECT if: checksum mismatch, size mismatch, zero bytes,       │     │ │
│  │   │             no recognized magic bytes                           │     │ │
│  │   │  Cost: ~50ms. No file parsing. Worker: CPU, 256MB RAM.          │     │ │
│  │   └──────────────────────────────┬──────────────────────────────────┘     │ │
│  │                                  │ PASS                                    │ │
│  │   ┌──────────────────────────────▼──────────────────────────────────┐     │ │
│  │   │  GATE 1: Type Detection & Whitelist Enforcement                 │     │ │
│  │   │  ────────────────────────────────────────────                   │     │ │
│  │   │  • Deep MIME detection via libmagic (file signatures)           │     │ │
│  │   │  • Multi-point inspection: header, footer, structural markers   │     │ │
│  │   │  • Polyglot detection (is this ALSO a ZIP? an ELF? HTML?)       │     │ │
│  │   │  • Match against tenant's allowed-formats whitelist             │     │ │
│  │   │                                                                 │     │ │
│  │   │  REJECT if: detected type not in whitelist, detected type ≠     │     │ │
│  │   │             declared type, polyglot detected, executable bits   │     │ │
│  │   │  Cost: ~100ms. Worker: CPU, 256MB RAM.                          │     │ │
│  │   └──────────────────────────────┬──────────────────────────────────┘     │ │
│  │                                  │ PASS                                    │ │
│  │   ┌──────────────────────────────▼──────────────────────────────────┐     │ │
│  │   │  GATE 2: Malware Scan (Multi-Engine)                            │     │ │
│  │   │  ────────────────────────────────────────────                   │     │ │
│  │   │  • ClamAV (signature-based, open source)                        │     │ │
│  │   │  • Commercial engine #2 (e.g., Windows Defender via ICAP)       │     │ │
│  │   │  • YARA rules (custom signatures for known document exploits)   │     │ │
│  │   │  • Hash lookup against VirusTotal / threat intel feed (async)   │     │ │
│  │   │                                                                 │     │ │
│  │   │  REJECT if: ANY engine reports a detection                      │     │ │
│  │   │  Cost: 1-30s depending on file size. Worker: CPU, 2GB RAM.      │     │ │
│  │   │  Scales horizontally. Streaming scan (never full file in mem).  │     │ │
│  │   └──────────────────────────────┬──────────────────────────────────┘     │ │
│  │                                  │ PASS                                    │ │
│  │   ┌──────────────────────────────▼──────────────────────────────────┐     │ │
│  │   │  GATE 3: Structural Validation (Sandboxed Parse)                │     │ │
│  │   │  ────────────────────────────────────────────                   │     │ │
│  │   │  • Format-specific structural validator in gVisor/Firecracker   │     │ │
│  │   │    sandbox with hard limits (CPU 60s, RAM 512MB, no network,    │     │ │
│  │   │    read-only filesystem, no fork())                             │     │ │
│  │   │  • PDF: page count sane, xref table valid, no /JavaScript       │     │ │
│  │   │    actions, no /Launch, no /EmbeddedFile over threshold,        │     │ │
│  │   │    no recursive object references, no external URL actions       │     │ │
│  │   │  • DOCX/XLSX: unzip safely (ratio check for zip bombs),         │     │ │
│  │   │    no VBA macros, no external references, valid XML (no XXE,    │     │ │
│  │   │    bounded entity expansion), no DDE fields                     │     │ │
│  │   │  • Image: dimensions sane (< 50K × 50K px), no excessive IDAT   │     │ │
│  │   │    chunks, valid color profile, EXIF stripped, no embedded      │     │ │
│  │   │    thumbnails containing executables                             │     │ │
│  │   │                                                                 │     │ │
│  │   │  REJECT if: parse fails, resource limit hit, dangerous feature  │     │ │
│  │   │             detected                                            │     │ │
│  │   │  Cost: 2-60s. Worker: CPU, 512MB RAM ceiling enforced.          │     │ │
│  │   └──────────────────────────────┬──────────────────────────────────┘     │ │
│  │                                  │ PASS                                    │ │
│  │   ┌──────────────────────────────▼──────────────────────────────────┐     │ │
│  │   │  GATE 4: Content Disarm & Reconstruction (CDR) — Optional       │     │ │
│  │   │  ────────────────────────────────────────────                   │     │ │
│  │   │  • Instead of passing original file downstream, rebuild a       │     │ │
│  │   │    SAFE COPY from extracted content only                        │     │ │
│  │   │  • PDF: render each page → re-encode as flat PDF/A (no actions, │     │ │
│  │   │    no scripts, no embedded files, no forms)                     │     │ │
│  │   │  • Image: decode → re-encode as plain PNG (strips all metadata  │     │ │
│  │   │    and potential steganographic payloads)                       │     │ │
│  │   │  • Rationale: even unknown exploits cannot survive a full       │     │ │
│  │   │    decode/re-encode cycle                                       │     │ │
│  │   │                                                                 │     │ │
│  │   │  Configurable per tenant. Enterprise-only feature.              │     │ │
│  │   │  Cost: 5-120s depending on document size. GPU-optional.         │     │ │
│  │   └──────────────────────────────┬──────────────────────────────────┘     │ │
│  │                                  │ PASS                                    │ │
│  └──────────────────────────────────┼───────────────────────────────────────┘ │
│                                     ▼                                          │
│                           ┌─────────────────────┐                              │
│                           │  S3 Trusted Bucket  │                              │
│                           │  (VALIDATED)        │                              │
│                           │  Server-side copy   │                              │
│                           │  from quarantine    │                              │
│                           └─────────┬───────────┘                              │
│                                     │                                          │
│                                     ▼                                          │
│                           ┌─────────────────────┐                              │
│                           │  Quarantine object   │                              │
│                           │  DELETED             │                              │
│                           └─────────────────────┘                              │
│                                     │                                          │
│                                     ▼ SQS event                                │
│                           ┌─────────────────────┐                              │
│                           │  ML Pipeline Stage   │                              │
│                           │  (Section 3.3)       │                              │
│                           └─────────────────────┘                              │
│                                                                                │
│   REJECTION PATH (any gate fails):                                             │
│   ┌──────────────────────────────────────────────────────────────────┐         │
│   │  1. Document status → VALIDATION_FAILED in PostgreSQL            │         │
│   │  2. Rejection details recorded (gate, reason code, scanner verdict)│        │
│   │  3. Webhook event: document.validation.failed                     │         │
│   │  4. Quarantine object MOVED (not deleted) to forensics bucket     │         │
│   │     (30-day retention) for potential manual review                 │         │
│   │  5. Metric emitted: validation_rejections_total{gate, reason}     │         │
│   │  6. If gate=2 (malware): additional alert to security team        │         │
│   └──────────────────────────────────────────────────────────────────┘         │
└────────────────────────────────────────────────────────────────────────────────┘
```

### C.2.1 Why Sequential Gates, Not Parallel

Validation gates run **sequentially**, not in parallel, for deliberate reasons:

| Reason | Explanation |
|---|---|
| **Cost efficiency** | Gate 0 (checksum) costs ~50ms. Gate 3 (sandboxed parse) costs up to 60s. Running all gates in parallel wastes 60s of sandboxed parsing on files that fail the 50ms checksum. At 10K uploads/min, that's significant wasted compute. |
| **Fail-fast feedback** | Users with accidentally corrupted files get rejection in < 200ms (Gates 0+1). Only structurally-valid-but-suspicious files pay the full 30-120s validation cost. |
| **Attack surface ordering** | Cheap, hard-to-exploit checks run first. Expensive, higher-attack-surface checks (parsers) only see files that have already passed signature scanning. A zero-day in the PDF parser is still behind Gates 0, 1, and 2. |
| **Simpler resource planning** | Sequential gates with known pass rates make queue depth per gate predictable. |

### C.2.2 Quarantine Bucket Isolation

```
┌──────────────────────────────────────────────────────────────────┐
│              Two-Bucket Isolation Model                            │
│                                                                    │
│   ┌────────────────────────┐      ┌────────────────────────┐      │
│   │  docs-quarantine       │      │  docs-trusted           │      │
│   │  (UNTRUSTED ZONE)      │      │  (VALIDATED ZONE)       │      │
│   ├────────────────────────┤      ├────────────────────────┤      │
│   │                        │      │                        │      │
│   │  IAM: ONLY validation  │      │  IAM: ML workers,      │      │
│   │  workers can GetObject  │      │  extraction workers,   │      │
│   │                        │      │  API download endpoint │      │
│   │  IAM: Presigned PUT    │      │                        │      │
│   │  from client (upload)  │      │  IAM: ONLY validation  │      │
│   │                        │      │  workers can PutObject │      │
│   │  NO cross-account      │      │  (server-side copy)    │      │
│   │  access                │      │                        │      │
│   │                        │      │  Cross-region          │      │
│   │  NO replication        │      │  replication enabled   │      │
│   │                        │      │                        │      │
│   │  Lifecycle: delete     │      │  Lifecycle: Standard → │      │
│   │  after 7 days          │      │  IA (30d) → Glacier    │      │
│   │  (stuck uploads)       │      │  (90d)                 │      │
│   │                        │      │                        │      │
│   │  Bucket policy: DENY   │      │  Bucket policy:        │      │
│   │  GetObject from any    │      │  standard tenant       │      │
│   │  non-validation role   │      │  access controls       │      │
│   │                        │      │                        │      │
│   │  VPC endpoint: only    │      │  VPC endpoint: app     │      │
│   │  validation subnet     │      │  subnets               │      │
│   └────────────────────────┘      └────────────────────────┘      │
│                                                                    │
│   Invariant: There is NO code path that reads an un-validated      │
│   object from docs-quarantine and passes it to any system other    │
│   than the validation gates. Enforced by IAM, not just code.       │
└──────────────────────────────────────────────────────────────────┘
```

---

## C.3 Gate 0: Transport Integrity Verification

**Purpose:** Detect corruption that occurred during upload before spending any cycles on content analysis.

### C.3.1 Checks Performed

```
┌──────────────────────────────────────────────────────────────────┐
│   Gate 0: Integrity Checks (No Parsing, Raw Bytes Only)            │
│                                                                    │
│   1. SIZE VERIFICATION                                             │
│      s3.HeadObject(bucket, key).ContentLength                      │
│        == declared_size_bytes (from upload initiation)             │
│                                                                    │
│      Fail conditions:                                              │
│      - size == 0 (upload aborted before data written)              │
│      - size != declared (truncated or client misreported)          │
│      - size > tenant_limit (presigned URL should prevent this,     │
│        but defense in depth)                                       │
│                                                                    │
│   2. CRYPTOGRAPHIC CHECKSUM VERIFICATION                           │
│      S3 computes SHA-256 server-side during multipart upload       │
│      (ChecksumAlgorithm: SHA256 set on CreateMultipartUpload)      │
│                                                                    │
│      s3.GetObjectAttributes(key).Checksum.ChecksumSHA256           │
│        == client_declared_sha256                                   │
│                                                                    │
│      Fail conditions:                                              │
│      - Mismatch → bits were flipped during upload OR client        │
│        computed hash incorrectly OR client is lying (either way,   │
│        we cannot trust this file)                                  │
│                                                                    │
│   3. PART INTEGRITY (Multipart Uploads)                            │
│      S3 per-part Content-MD5 headers are validated by S3 itself    │
│      on each PUT. If a part arrives corrupted, S3 rejects that     │
│      PUT with 400 BadDigest BEFORE the part is stored.             │
│                                                                    │
│      Gate 0 additionally verifies:                                 │
│      - All declared part numbers are present in completed object   │
│      - No part has size 0                                          │
│      - Composite ETag matches expected multipart pattern           │
│                                                                    │
│   4. MAGIC BYTE EXISTENCE CHECK                                    │
│      Ranged GET: bytes 0-8191 (first 8KB)                          │
│      Ranged GET: bytes [size-8192, size-1] (last 8KB)              │
│                                                                    │
│      Check: Does ANY known file signature exist in the header?     │
│      This is NOT type validation (that's Gate 1). This is a        │
│      sanity check: "is this even a structured file, or 2GB of      │
│      random garbage?"                                              │
│                                                                    │
│      Fail conditions:                                              │
│      - First 8KB contains no recognized file signature             │
│      - Last 8KB does not contain expected trailer for format       │
│        (e.g., PDF must have "%%EOF" near end)                      │
└──────────────────────────────────────────────────────────────────┘
```

### C.3.2 Why Server-Side SHA-256 is Critical

Client-computed hashes alone are insufficient: a malicious client can send `hash("safe.pdf")` but upload `malware.pdf`. We need three-way agreement:

```
        Client says            S3 computed           Gate 0 verifies
   ┌─────────────────┐    ┌─────────────────┐   ┌─────────────────┐
   │ "My file's hash │    │ "The bytes I    │   │ client_declared │
   │  is abc123"     │    │  received hash  │──►│ == s3_computed? │
   │                 │    │  to abc123"     │   │ → YES: file     │
   │ (untrusted)     │    │ (trusted,       │   │   intact + client
   │                 │    │  AWS-computed)  │   │   honest        │
   └─────────────────┘    └─────────────────┘   │ → NO: reject    │
                                                 └─────────────────┘
```

If the client is honest and the network was reliable → all three agree → pass.
If bits flipped in transit → S3-computed ≠ client-declared → fail.
If client lied about the hash → S3-computed ≠ client-declared → fail.
If S3 storage is corrupt (11 nines durability, but non-zero) → periodic integrity re-check catches this.

### C.3.3 Gate 0 Performance

| Metric | Value |
|---|---|
| Latency p50 | 40ms (2× S3 HeadObject + 2× 8KB ranged GET) |
| Latency p99 | 150ms |
| Memory per document | < 32KB (only the 2×8KB buffers + metadata) |
| Expected pass rate | ~99.8% (honest users, reliable networks) |
| Throughput per worker | ~20 docs/sec |
| Worker sizing | 256MB RAM, 0.25 vCPU |

---

## C.4 Gate 1: Type Detection & Whitelist Enforcement

**Purpose:** Determine the actual file type from byte content (ignoring declared type) and reject anything not on the tenant's explicit whitelist.

### C.4.1 Multi-Point Magic Byte Detection

Naïve magic byte detection checks only the first 4-8 bytes. This is easily defeated by polyglot files. Gate 1 uses multi-point inspection:

```
┌──────────────────────────────────────────────────────────────────┐
│   Multi-Point File Type Detection                                  │
│                                                                    │
│   Input: Ranged reads from S3 (no full download)                   │
│                                                                    │
│   ┌───────────────────────────────────────────────────────────┐   │
│   │  Region 1: Header (bytes 0-8191)                           │   │
│   │                                                            │   │
│   │  Checked signatures:                                        │   │
│   │    PDF:  starts with "%PDF-" in first 1024 bytes            │   │
│   │    PNG:  exactly "\x89PNG\r\n\x1a\n" at offset 0            │   │
│   │    JPEG: exactly "\xFF\xD8\xFF" at offset 0                 │   │
│   │    TIFF: "II*\x00" or "MM\x00*" at offset 0                 │   │
│   │    ZIP:  "PK\x03\x04" anywhere in first 4KB (DOCX/XLSX      │   │
│   │          are ZIP containers)                                │   │
│   │    ELF:  "\x7fELF" at offset 0 → ALWAYS REJECT              │   │
│   │    PE:   "MZ" at offset 0 → ALWAYS REJECT                   │   │
│   │    Mach-O: "\xfe\xed\xfa\xce" etc → ALWAYS REJECT           │   │
│   └───────────────────────────────────────────────────────────┘   │
│                                                                    │
│   ┌───────────────────────────────────────────────────────────┐   │
│   │  Region 2: Footer (bytes [size-8192, size-1])              │   │
│   │                                                            │   │
│   │  Checked signatures:                                        │   │
│   │    PDF:  must contain "%%EOF" within last 1024 bytes        │   │
│   │    PNG:  must end with IEND chunk "IEND\xae\x42\x60\x82"   │   │
│   │    JPEG: must end with "\xFF\xD9"                           │   │
│   │    ZIP:  must contain End of Central Directory record       │   │
│   │          "PK\x05\x06" within last 64KB (spec allows         │   │
│   │          trailing data, but we restrict to last 64KB)       │   │
│   └───────────────────────────────────────────────────────────┘   │
│                                                                    │
│   ┌───────────────────────────────────────────────────────────┐   │
│   │  Region 3: Structural Markers (sampled offsets)            │   │
│   │                                                            │   │
│   │  For ZIP-based formats (DOCX, XLSX, PPTX):                 │   │
│   │    Read End of Central Directory → parse CD offset →       │   │
│   │    ranged GET to CD → verify [Content_Types].xml exists    │   │
│   │                                                            │   │
│   │  For PDF:                                                   │   │
│   │    Find "startxref" near EOF → read offset → ranged GET    │   │
│   │    to that offset → verify "xref" or "obj" token present   │   │
│   │                                                            │   │
│   │  This catches: ZIP header with garbage body, PDF header    │   │
│   │  with garbage cross-reference table                        │   │
│   └───────────────────────────────────────────────────────────┘   │
│                                                                    │
│   Output: detected_type ∈ {pdf, png, jpeg, tiff, docx, xlsx,      │
│           pptx, txt, csv, UNKNOWN}                                 │
│                                                                    │
│   Confidence score: based on how many markers matched              │
│   (header only = LOW, header+footer = MEDIUM,                      │
│    header+footer+structural = HIGH)                                │
│                                                                    │
│   REJECT if: confidence < MEDIUM                                   │
└──────────────────────────────────────────────────────────────────┘
```

### C.4.2 Polyglot Detection

A polyglot file is valid as multiple formats simultaneously. Classic example: a file that is both a valid PDF and a valid ZIP (append ZIP data after `%%EOF`; PDF readers stop at EOF, ZIP readers scan backwards from end).

```
┌──────────────────────────────────────────────────────────────────┐
│   Polyglot Detection: Check for ALL signatures, not just ONE       │
│                                                                    │
│   detected_types = []                                              │
│                                                                    │
│   FOR EACH known_signature IN all_known_signatures:                │
│       IF signature_present_in(file_regions, known_signature):      │
│           detected_types.append(known_signature.type)              │
│                                                                    │
│   ┌──────────────────────────────────────────────────────────┐    │
│   │  len(detected_types) == 0                                 │    │
│   │  → REJECT (unrecognized format)                           │    │
│   ├──────────────────────────────────────────────────────────┤    │
│   │  len(detected_types) == 1                                 │    │
│   │  → PASS to whitelist check                                │    │
│   ├──────────────────────────────────────────────────────────┤    │
│   │  len(detected_types) > 1                                  │    │
│   │  → Check if combination is expected:                      │    │
│   │    • {zip, docx} → OK (DOCX *is* a ZIP)                  │    │
│   │    • {zip, xlsx} → OK                                     │    │
│   │    • {zip, jar}  → REJECT (why does a document contain    │    │
│   │                    Java bytecode?)                        │    │
│   │    • {pdf, zip}  → REJECT (classic polyglot attack)       │    │
│   │    • {pdf, html} → REJECT (Rosetta Flash style)           │    │
│   │    • {png, zip}  → REJECT (image with hidden archive)     │    │
│   │    • ANY combination with {elf, pe, macho, script} → REJECT│   │
│   │  → If combination not in expected_polyglots whitelist:     │    │
│   │    REJECT with reason "polyglot_detected"                 │    │
│   └──────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

### C.4.3 Tenant Whitelist Enforcement

```sql
CREATE TABLE tenant_format_whitelist (
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    mime_type     VARCHAR(64) NOT NULL,   -- Canonical: "application/pdf", not ".pdf"
    max_size_bytes BIGINT,                -- NULL = use tier default
    enabled       BOOLEAN NOT NULL DEFAULT true,

    PRIMARY KEY (tenant_id, mime_type)
);

-- Default whitelists populated on tenant creation based on plan tier:
--   Free: pdf, png, jpeg (max 500MB)
--   Pro:  pdf, png, jpeg, tiff, docx, xlsx (max 2GB)
--   Enterprise: configurable, defaults to all supported (max 2GB)
```

**Important:** The whitelist is checked against the **detected** type (from magic bytes), never against the user-declared Content-Type or filename extension. A user can name their file `invoice.pdf` and send `Content-Type: application/pdf` all they want — if the magic bytes say it's an executable, it's rejected.

### C.4.4 Declared vs Detected Mismatch Handling

```
┌──────────────────────────────────────────────────────────────────┐
│   Declared vs Detected Type Matrix                                 │
│                                                                    │
│                    │  Detected type IS    │  Detected type NOT     │
│                    │  in tenant whitelist │  in tenant whitelist   │
│   ─────────────────┼─────────────────────┼──────────────────────  │
│   Declared == Det. │  PASS               │  REJECT                │
│                    │  (honest, whitelisted)│ (honest, not allowed) │
│   ─────────────────┼─────────────────────┼──────────────────────  │
│   Declared != Det. │  REJECT + WARN       │  REJECT + ALERT        │
│                    │  (client bug or       │  (likely evasion      │
│                    │   masquerade attempt; │   attempt — escalate   │
│                    │   reject even though  │   to security team)    │
│                    │   type is allowed)    │                        │
│                                                                    │
│   Rationale for rejecting "Declared != Detected, Detected allowed": │
│   If client says "this is a PDF" but it's actually a PNG (even      │
│   though PNG is whitelisted), something is wrong. Either the        │
│   client integration is buggy (they'll want to know) or this is     │
│   deliberate evasion. Fail closed.                                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## C.5 Gate 2: Multi-Engine Malware Scan

**Purpose:** Detect known malware, exploits, and suspicious patterns using multiple independent scanning engines.

### C.5.1 Why Multiple Engines

No single AV engine detects everything. Detection rates vary by threat family. Combining engines (defense in depth again) significantly increases coverage:

| Configuration | Approximate Detection Rate |
|---|---|
| ClamAV alone | ~60% of known document malware |
| Commercial engine alone | ~85% |
| ClamAV + Commercial | ~92% (complementary signature databases) |
| ClamAV + Commercial + YARA | ~95% (YARA catches document-specific exploit patterns) |
| All above + threat intel hash feed | ~97% (catches very recent samples not yet in signatures) |

The remaining ~3% is why Gate 3 (sandboxed parse) and Gate 4 (CDR) exist.

### C.5.2 Scanner Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Multi-Engine Scan Architecture                          │
│                                                                            │
│   Validation Worker (orchestrator)                                         │
│          │                                                                 │
│          │  S3 ranged stream (8MB chunks, never full file in memory)       │
│          │                                                                 │
│          ├──────────────────┬──────────────────┬──────────────────────┐   │
│          ▼                  ▼                  ▼                      ▼   │
│   ┌─────────────┐   ┌─────────────────┐  ┌─────────────┐   ┌─────────────┐│
│   │  ClamAV     │   │  Commercial AV  │  │  YARA       │   │  Hash Lookup ││
│   │  (clamd     │   │  via ICAP       │  │  Engine     │   │  (async)     ││
│   │   daemon)   │   │  sidecar        │  │             │   │              ││
│   │             │   │                 │  │             │   │              ││
│   │  INSTREAM   │   │  RESPMOD        │  │  yara-rules │   │  Send SHA-256││
│   │  protocol   │   │  request        │  │  scan       │   │  to threat   ││
│   │  (streaming)│   │  (streaming)    │  │             │   │  intel feed  ││
│   │             │   │                 │  │  Ruleset:   │   │  (VirusTotal,││
│   │  Signatures │   │  Signatures     │  │  - CVE      │   │   internal   ││
│   │  updated    │   │  updated        │  │    exploits │   │   feed)      ││
│   │  hourly     │   │  (vendor push)  │  │  - Macro    │   │              ││
│   │  (freshclam)│   │                 │  │    heuristics│  │  NON-BLOCKING││
│   │             │   │                 │  │  - Shellcode│   │  (don't wait ││
│   │             │   │                 │  │    patterns │   │   for result)││
│   └──────┬──────┘   └────────┬────────┘  └──────┬──────┘   └──────┬──────┘│
│          │                   │                   │                 │       │
│          │  verdict          │ verdict           │ verdict         │ async │
│          ▼                   ▼                   ▼                 │       │
│   ┌──────────────────────────────────────────────────────┐         │       │
│   │            Verdict Aggregation                       │         │       │
│   │                                                       │         │       │
│   │   ANY engine = MALICIOUS → REJECT (no voting, any     │         │       │
│   │   detection is a detection)                           │         │       │
│   │                                                       │         │       │
│   │   ANY engine = TIMEOUT/ERROR → REJECT (fail closed;   │         │       │
│   │   operator alert emitted)                             │         │       │
│   │                                                       │         │       │
│   │   ALL engines = CLEAN → PASS to Gate 3                │         │       │
│   └──────────────────────────────────────────────────────┘         │       │
│                              │                                      │       │
│                              │  ┌───────────────────────────────────┘       │
│                              │  │                                           │
│                              │  │  Async result handler:                    │
│                              │  │  If hash lookup returns MALICIOUS after   │
│                              │  │  document already passed Gate 2:          │
│                              │  │  → Mark document as SUSPENDED             │
│                              │  │  → Send webhook: document.suspended        │
│                              │  │  → Delete from trusted bucket              │
│                              │  │  → Alert security team                     │
│                              ▼  ▼                                           │
│                     ┌──────────────────────┐                                │
│                     │   Gate 3             │                                │
│                     └──────────────────────┘                                │
└──────────────────────────────────────────────────────────────────────────┘
```

### C.5.3 Streaming Scan for 2GB Files

Loading a 2GB file into memory to scan it would require 2GB+ RAM per concurrent scan — untenable at scale. All engines must operate in streaming mode:

```
┌──────────────────────────────────────────────────────────────────┐
│   Streaming Scan Protocol (ClamAV INSTREAM)                        │
│                                                                    │
│   Worker                          clamd daemon                     │
│   ──────                          ────────────                     │
│                                                                    │
│   TCP connect → clamd:3310                                         │
│                                                                    │
│   send "zINSTREAM\0"                                               │
│                                                                    │
│   FOR chunk IN s3_object.stream(chunk_size=8MB):                  │
│       send uint32(len(chunk))      # length prefix                 │
│       send chunk                    # raw bytes                    │
│                                    ───► clamd scans chunk          │
│                                         (maintains internal state  │
│                                          across chunks — signatures │
│                                          that span chunk boundaries │
│                                          are correctly detected)    │
│                                                                    │
│   send uint32(0)                    # zero length = EOF            │
│                                                                    │
│   read response                     # "stream: OK" or              │
│                                     # "stream: Eicar-Test-Signature│
│                                     #  FOUND"                       │
│                                                                    │
│   Memory footprint: 8MB (one chunk buffer) regardless of file size │
│   Network: 2GB transferred once (S3 → worker → clamd, all          │
│   intra-VPC, no egress cost)                                       │
└──────────────────────────────────────────────────────────────────┘
```

### C.5.4 YARA Rules for Document-Specific Threats

Generic AV engines are optimized for executables. Document exploits need targeted rules:

```
rule PDF_JavaScript_Action {
    meta:
        description = "PDF contains JavaScript action — common vector for CVE exploits"
        severity = "medium"
    strings:
        $js1 = "/JavaScript" ascii
        $js2 = "/JS" ascii
        $action = "/OpenAction" ascii
        $action2 = "/AA" ascii         // Additional Actions
    condition:
        uint32(0) == 0x46445025 and   // %PDF
        any of ($js*) and any of ($action*)
}

rule Office_VBA_Macro {
    meta:
        description = "Office document contains VBA macros"
        severity = "high"
    strings:
        $vba1 = "vbaProject.bin" ascii
        $vba2 = "Attribute VB_" ascii
        $ole = { D0 CF 11 E0 A1 B1 1A E1 }   // OLE2 compound doc
        $zip = { 50 4B 03 04 }                // OOXML
    condition:
        ($ole at 0 or $zip at 0) and any of ($vba*)
}

rule ZIP_Bomb_Heuristic {
    meta:
        description = "ZIP central directory claims huge uncompressed size"
        severity = "high"
    condition:
        // Check End of Central Directory: if total uncompressed size
        // > 100× compressed size, likely a decompression bomb
        // (Implemented as a YARA module callback, not pure signature)
        zip.max_compression_ratio > 100
}

rule PDF_Launch_Action {
    meta:
        description = "PDF with /Launch action — can execute external programs"
        severity = "critical"
    strings:
        $launch = "/Launch" ascii
        $pdf = "%PDF"
    condition:
        $pdf at 0 and $launch
}
```

**Rule maintenance:** YARA rules are version-controlled, reviewed by the security team, and deployed via the same GitOps pipeline as application code. Rule updates do not require worker redeployment — rules are reloaded from a shared volume on SIGHUP.

### C.5.5 Scanner Signature Freshness

| Engine | Update Mechanism | Frequency | Staleness Alert |
|---|---|---|---|
| ClamAV | `freshclam` cron (DaemonSet sidecar) | Every hour | Alert if signature DB > 24h old |
| Commercial AV | Vendor push via ICAP server | Vendor-determined (~hourly) | Alert if update fails 3× consecutively |
| YARA | GitOps (rules in repo, mounted as ConfigMap) | Per-commit (security team PR) | N/A (version-controlled) |
| Threat intel hash feed | API pull | Every 15 min | Alert if API unreachable > 1h |

**During signature update failure:** Gate 2 continues scanning with stale signatures (degraded but not failed). Alert fires to ops team. After 48h of failed updates, Gate 2 switches to FAIL-CLOSED mode (all documents rejected) until signatures are restored — we will not process documents with signatures older than 48h.

---

## C.6 Gate 3: Sandboxed Structural Validation

**Purpose:** Parse the file with a format-specific parser to verify structural validity and detect dangerous features. This is where parsers can be exploited, so **everything runs in a sandbox**.

### C.6.1 Sandbox Architecture

```
┌────────────────────────────────────────────────────────────────────────┐
│                     Sandboxed Parser Architecture                       │
│                                                                        │
│   Validation Worker (host process)                                     │
│   ┌──────────────────────────────────────────────────────────────────┐ │
│   │                                                                   │ │
│   │   1. Determine format (from Gate 1 result)                        │ │
│   │   2. Select appropriate parser sandbox image                      │ │
│   │   3. Spawn sandbox:                                               │ │
│   │                                                                   │ │
│   │   ┌─────────────────────────────────────────────────────────┐    │ │
│   │   │        gVisor Sandbox (runsc)                           │    │ │
│   │   │        — OR —                                            │    │ │
│   │   │        Firecracker microVM (stronger isolation,          │    │ │
│   │   │        ~125ms cold start)                                │    │ │
│   │   │                                                          │    │ │
│   │   │   Resource limits (enforced by sandbox, not app code):   │    │ │
│   │   │   ┌────────────────────────────────────────────────┐    │    │ │
│   │   │   │  CPU time:        60 seconds (hard kill)       │    │    │ │
│   │   │   │  Wall clock:      120 seconds (hard kill)      │    │    │ │
│   │   │   │  Memory:          512MB (OOM kill)             │    │    │ │
│   │   │   │  Disk write:      100MB (tmpfs, capped)        │    │    │ │
│   │   │   │  File descriptors: 64                          │    │    │ │
│   │   │   │  Processes:       no fork() / clone() allowed  │    │    │ │
│   │   │   │  Network:         NONE (seccomp block all      │    │    │ │
│   │   │   │                    socket syscalls)            │    │    │ │
│   │   │   │  Filesystem:      Read-only bind mount of      │    │    │ │
│   │   │   │                   file + tmpfs for scratch     │    │    │ │
│   │   │   │  Syscall filter:  seccomp-bpf whitelist        │    │    │ │
│   │   │   │                   (read, write to stdout,      │    │    │ │
│   │   │   │                    mmap, brk, exit)            │    │    │ │
│   │   │   │  Capabilities:    ALL dropped                  │    │    │ │
│   │   │   │  User:            non-root (UID 65534)         │    │    │ │
│   │   │   └────────────────────────────────────────────────┘    │    │ │
│   │   │                                                          │    │ │
│   │   │   ┌────────────────────────────────────────────────┐    │    │ │
│   │   │   │        Parser Process                          │    │    │ │
│   │   │   │                                                │    │    │ │
│   │   │   │   Format-specific validator:                   │    │    │ │
│   │   │   │   • pdf_validator (qpdf --check + custom rules)│    │    │ │
│   │   │   │   • image_validator (Pillow safe mode +        │    │    │ │
│   │   │   │     dimension checks)                          │    │    │ │
│   │   │   │   • ooxml_validator (defusedxml + zip ratio    │    │    │ │
│   │   │   │     check + macro detector)                    │    │    │ │
│   │   │   │                                                │    │    │ │
│   │   │   │   Input: /input/doc (read-only bind mount)     │    │    │ │
│   │   │   │   Output: JSON to stdout                       │    │    │ │
│   │   │   │     { "valid": true/false,                     │    │    │ │
│   │   │   │       "page_count": N,                         │    │    │ │
│   │   │   │       "warnings": [...],                       │    │    │ │
│   │   │   │       "dangerous_features": [...] }            │    │    │ │
│   │   │   └────────────────────────────────────────────────┘    │    │ │
│   │   │                                                          │    │ │
│   │   │   Exit codes:                                            │    │ │
│   │   │     0 = valid, no dangerous features                     │    │ │
│   │   │     1 = valid, but dangerous features found → REJECT     │    │ │
│   │   │     2 = invalid / parse error → REJECT                   │    │ │
│   │   │    137 = killed (resource limit) → REJECT + ALERT        │    │ │
│   │   │          (possible bomb or exploit attempt)              │    │ │
│   │   └─────────────────────────────────────────────────────────┘    │ │
│   │                                                                   │ │
│   │   4. Read exit code + stdout JSON                                 │ │
│   │   5. If sandbox killed or timed out → REJECT, emit alert metric   │ │
│   │      (sandbox kills are a STRONG signal of attack)                │ │
│   └──────────────────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────────────────┘
```

**Why gVisor/Firecracker over plain container:** A plain Docker container shares the host kernel. A kernel exploit in the file parser gives the attacker the worker node. gVisor intercepts syscalls in userspace (the parser never talks to the real kernel). Firecracker runs a separate kernel entirely (microVM). Either is acceptable; Firecracker provides stronger isolation at ~100ms cold-start cost.

### C.6.2 PDF Structural Validation Rules

```
┌──────────────────────────────────────────────────────────────────┐
│   PDF Validator Checks                                             │
│                                                                    │
│   STRUCTURAL VALIDITY:                                             │
│   ☑ Header "%PDF-x.y" present, x.y ∈ {1.0..1.7, 2.0}              │
│   ☑ Trailer contains valid /Root and /Size entries                 │
│   ☑ Cross-reference table (xref) parseable, all offsets point      │
│     within file bounds                                             │
│   ☑ All indirect object references resolve (no dangling refs)      │
│   ☑ Page tree is acyclic (detect recursive /Kids references)       │
│   ☑ Page count < 10,000 (configurable per tenant)                  │
│   ☑ Object count < 100,000                                         │
│   ☑ Stream lengths match declared /Length                          │
│   ☑ If encrypted: only standard security handler, no custom        │
│     crypt filters                                                  │
│                                                                    │
│   DANGEROUS FEATURE DETECTION (configurable reject/strip):         │
│   ☒ /JavaScript or /JS actions anywhere in document                │
│   ☒ /Launch actions (execute external programs)                    │
│   ☒ /URI actions pointing to non-http(s) schemes                   │
│   ☒ /SubmitForm actions                                            │
│   ☒ /GoToR actions (remote go-to, can reference external files)    │
│   ☒ /EmbeddedFile streams > 10MB total (file-within-file smuggling)│
│   ☒ /RichMedia annotations (Flash, 3D content)                     │
│   ☒ XFA forms (XML Forms Architecture — complex, rarely needed)    │
│                                                                    │
│   RESOURCE EXHAUSTION DETECTION:                                   │
│   ☒ Any single content stream > 500MB uncompressed                 │
│   ☒ Decompression ratio > 100:1 for any stream                     │
│   ☒ Page dimensions > 200 inches on any side                       │
│   ☒ Image XObject dimensions > 50,000 px on any side               │
│   ☒ Nested Form XObjects > 10 levels deep                          │
│                                                                    │
│   Output: {valid: bool, page_count: int, features_blocked: [...]}  │
└──────────────────────────────────────────────────────────────────┘
```

### C.6.3 OOXML (DOCX/XLSX/PPTX) Validation Rules

```
┌──────────────────────────────────────────────────────────────────┐
│   OOXML Validator Checks                                           │
│                                                                    │
│   ZIP CONTAINER VALIDITY:                                          │
│   ☑ Valid ZIP structure (local headers, central directory, EOCD)   │
│   ☑ No overlapping file entries (ZIP manipulation detection)       │
│   ☑ Decompression ratio < 100:1 across all entries                 │
│   ☑ Total uncompressed size < 5GB (even for a 2GB compressed file) │
│   ☑ Entry count < 10,000 (sane upper bound)                        │
│   ☑ No path traversal in entry names (no "../", no absolute paths) │
│   ☑ [Content_Types].xml present and parseable                      │
│                                                                    │
│   XML SAFETY (using defusedxml, not stdlib):                       │
│   ☒ External entity (XXE) expansion disabled                       │
│   ☒ Billion laughs / entity expansion bomb detection               │
│     (entity depth < 3, expansion size < 10× document size)         │
│   ☒ External DTD loading disabled                                  │
│   ☑ All XML files in archive parse without error                   │
│                                                                    │
│   DANGEROUS FEATURE DETECTION:                                     │
│   ☒ vbaProject.bin present → VBA macros → REJECT (or strip)        │
│   ☒ External relationships (http:// or file:// targets)            │
│   ☒ OLE objects embedded (oleObject*.bin) — binary-in-binary       │
│   ☒ DDE (Dynamic Data Exchange) fields — can execute commands      │
│   ☒ ActiveX controls                                               │
│   ☒ Custom XML parts referencing external schemas                  │
│                                                                    │
│   RESOURCE LIMITS:                                                 │
│   ☑ Sheet count (XLSX) < 1,000                                     │
│   ☑ Row count per sheet < 1,000,000 (Excel max, but we cap lower)  │
│   ☑ Slide count (PPTX) < 10,000                                    │
│   ☑ Embedded images: each < 50MB, total < 500MB                    │
└──────────────────────────────────────────────────────────────────┘
```

### C.6.4 Image Validation Rules

```
┌──────────────────────────────────────────────────────────────────┐
│   Image Validator Checks                                           │
│                                                                    │
│   STRUCTURAL VALIDITY:                                             │
│   ☑ Header magic matches format (re-verify Gate 1 finding)         │
│   ☑ Declared dimensions parseable from header WITHOUT decoding     │
│     the full image                                                 │
│   ☑ Declared dimensions ≤ 50,000 × 50,000 pixels                   │
│   ☑ Declared dimensions × channels × bit_depth / 8 ≤ 4GB           │
│     (prevents allocation bombs: a PNG claiming 2^31 × 2^31 would   │
│      try to allocate exabytes when decoded)                        │
│   ☑ File size is consistent with declared dimensions (heuristic:   │
│     raw image data should be within 1000:1 compression ratio)      │
│                                                                    │
│   PNG-SPECIFIC:                                                    │
│   ☑ IHDR chunk first, IEND chunk last                              │
│   ☑ Chunk lengths and CRCs valid for all chunks                    │
│   ☑ Sum of IDAT chunk lengths is reasonable vs declared dimensions │
│   ☒ No private/unknown ancillary chunks > 1MB (can hide payloads)  │
│                                                                    │
│   JPEG-SPECIFIC:                                                   │
│   ☑ SOI marker at start, EOI marker at end                         │
│   ☑ SOF (Start of Frame) marker present with valid dimensions      │
│   ☒ No trailing data after EOI marker (polyglot smuggling)         │
│                                                                    │
│   TIFF-SPECIFIC:                                                   │
│   ☑ IFD entries point within file bounds                           │
│   ☑ IFD entry count < 10,000                                       │
│   ☑ No IFD chain loops                                             │
│   ☒ No embedded executables in custom tags                         │
│                                                                    │
│   METADATA STRIPPING (applied on pass, not a reject condition):    │
│   • EXIF removed (can contain GPS, device serials — privacy)       │
│   • XMP removed                                                    │
│   • ICC profile validated (oversized profiles can be exploited)    │
│     or replaced with sRGB                                          │
│   • Embedded thumbnails removed (can be entirely different images) │
└──────────────────────────────────────────────────────────────────┘
```

### C.6.5 Sandbox Kill as a Security Signal

When the sandbox's resource limits kill the parser process (OOM, CPU timeout, wall-clock timeout), this is treated as a **high-severity security event**, not a transient error:

```
Sandbox killed (exit 137 or no exit within wall-clock limit):
   │
   ▼
Document REJECTED (reason: "sandbox_resource_limit_exceeded")
   │
   ▼
Metric emitted: validation_sandbox_kills_total{format, tenant_id}
   │
   ▼
If tenant's sandbox_kill_rate > 5% over rolling 1-hour window:
   │
   ├── Alert security team (possible targeted attack or fuzzing)
   ├── Auto-throttle tenant to 10% of normal upload rate
   └── Flag tenant for manual review

If global sandbox_kill_rate > 1% over rolling 1-hour window:
   │
   ├── P1 alert (possible zero-day being actively exploited)
   └── Consider temporarily disabling the affected format's parser
       (fail that format entirely rather than risk exploitation)
```

A legitimate user uploading a normal document will never trigger a sandbox kill. Sandbox kills almost always indicate either (a) a decompression bomb, (b) a fuzzer probing for parser crashes, or (c) an active exploit attempt.

---

## C.7 Gate 4: Content Disarm & Reconstruction (CDR) — Optional

**Purpose:** For the highest security tier, don't pass the original file downstream at all. Instead, extract the meaningful content and rebuild a clean file from scratch.

### C.7.1 CDR Principle

```
┌──────────────────────────────────────────────────────────────────┐
│   CDR: The Nuclear Option                                          │
│                                                                    │
│   Traditional validation: "Is this file safe?"                     │
│   CDR:                    "Make this file safe."                   │
│                                                                    │
│   Original file ──► Parse ──► Extract semantic content ──►         │
│                                          │                         │
│                              ┌───────────▼────────────┐            │
│                              │  Discarded:            │            │
│                              │  • Scripts             │            │
│                              │  • Macros              │            │
│                              │  • Embedded files      │            │
│                              │  • Metadata            │            │
│                              │  • Annotations         │            │
│                              │  • Forms               │            │
│                              │  • ANY active content  │            │
│                              │  • Unknown structures  │            │
│                              │  • Original byte layout│            │
│                              └────────────────────────┘            │
│                                          │                         │
│                               Kept content only:                   │
│                               • Text (Unicode, no styling attack)  │
│                               • Raster images (re-encoded)         │
│                               • Basic layout (pages, tables)       │
│                                          │                         │
│                                          ▼                         │
│                               ┌────────────────────────┐           │
│                               │  Rebuild from scratch  │           │
│                               │  using OUR encoder     │           │
│                               │  (known-safe output)   │           │
│                               └────────────────────────┘           │
│                                          │                         │
│                                          ▼                         │
│                               Clean file → downstream pipeline     │
│                                                                    │
│   Why this works: Even an unknown zero-day exploit embedded in     │
│   the original file's byte structure cannot survive being fully    │
│   interpreted and re-serialized by a different encoder. The        │
│   exploit bytes are simply not copied to the output.               │
└──────────────────────────────────────────────────────────────────┘
```

### C.7.2 CDR Implementation Per Format

| Format | Extraction Method | Reconstruction Target | Information Loss |
|---|---|---|---|
| **PDF** | Render each page to raster (300 DPI) via poppler/pdfium, extract text layer via pdftotext | PDF/A-1b: flat PDF, embedded fonts, no actions, no scripts, no forms. Each page is a single image XObject + text overlay. | Interactive features (forms, links), precise vector graphics fidelity, original fonts if not embeddable |
| **DOCX** | Extract text via python-docx, extract inline images (re-encoded) | New DOCX built from blank template: paragraphs, tables, images only. No macros, no OLE, no external refs. | Complex styling, track changes, comments, headers/footers with fields, custom XML |
| **XLSX** | Extract cell values (formulas evaluated to results, not preserved as formulas) via openpyxl in safe mode | New XLSX: values only, basic formatting (bold, borders, number formats). No formulas, no macros, no data connections. | Formulas (replaced with calculated values), pivot tables, charts, external data sources |
| **Image** | Decode to raw RGB(A) raster via Pillow safe mode | Re-encode as PNG (lossless) or JPEG quality 95 (lossy formats). All metadata stripped. sRGB color profile. | Original metadata (EXIF, XMP), original encoding parameters, ICC profile |

### C.7.3 When to Enable CDR

| Tenant Configuration | CDR Behavior |
|---|---|
| **CDR disabled** (default for Free/Pro) | Gates 0-3 only. Original file (if passing all gates) copied to trusted bucket. |
| **CDR enabled** (Enterprise opt-in) | Gates 0-3 + Gate 4. Original file **discarded**. Only the reconstructed file reaches the trusted bucket. |
| **CDR strict mode** (Enterprise, highest security) | CDR enabled + any reconstruction failure = REJECT (no fallback to original). |

**Trade-off:** CDR adds 5-120s latency and destroys non-essential document features. Appropriate for tenants in regulated industries (finance, healthcare, government) where even a small risk of malware in processed documents is unacceptable. Inappropriate for tenants who need pixel-perfect fidelity.

---

## C.8 Rejection Handling & Forensics

### C.8.1 Rejection Taxonomy

```
┌──────────────────────────────────────────────────────────────────┐
│   Rejection Reason Codes (exposed in webhook payload + API)        │
│                                                                    │
│   GATE 0 — Integrity                                               │
│   ├── INTEGRITY_CHECKSUM_MISMATCH                                  │
│   ├── INTEGRITY_SIZE_MISMATCH                                      │
│   ├── INTEGRITY_ZERO_BYTES                                         │
│   ├── INTEGRITY_MISSING_PARTS                                      │
│   └── INTEGRITY_NO_SIGNATURE       (no recognizable file format)   │
│                                                                    │
│   GATE 1 — Type                                                    │
│   ├── TYPE_NOT_WHITELISTED                                         │
│   ├── TYPE_DECLARED_MISMATCH       (declared ≠ detected)           │
│   ├── TYPE_POLYGLOT_DETECTED                                       │
│   ├── TYPE_EXECUTABLE_DETECTED                                     │
│   └── TYPE_CONFIDENCE_LOW          (couldn't reliably determine)   │
│                                                                    │
│   GATE 2 — Malware                                                 │
│   ├── MALWARE_SIGNATURE_MATCH      {engine, signature_name}        │
│   ├── MALWARE_YARA_MATCH           {rule_name}                     │
│   ├── MALWARE_HASH_KNOWN_BAD       {feed_name}                     │
│   └── MALWARE_SCANNER_TIMEOUT      (fail closed)                   │
│                                                                    │
│   GATE 3 — Structure                                               │
│   ├── STRUCTURE_PARSE_ERROR        {parser_message}                │
│   ├── STRUCTURE_DANGEROUS_FEATURE  {feature_name}                  │
│   ├── STRUCTURE_LIMIT_EXCEEDED     {limit_name, limit, actual}     │
│   ├── STRUCTURE_SANDBOX_KILLED     (high-severity security signal) │
│   └── STRUCTURE_DECOMPRESSION_BOMB                                 │
│                                                                    │
│   GATE 4 — CDR                                                     │
│   ├── CDR_RECONSTRUCTION_FAILED                                    │
│   └── CDR_CONTENT_NOT_EXTRACTABLE                                  │
│                                                                    │
│   Each rejection includes:                                          │
│   • Reason code (machine-parseable, stable across versions)         │
│   • Human-readable message                                          │
│   • Remediation hint (where applicable: "re-upload", "contact       │
│     support", "file format not supported on your plan")             │
│   • NO raw error details that could aid an attacker (no stack       │
│     traces, no library version info, no exact byte offsets)         │
└──────────────────────────────────────────────────────────────────┘
```

### C.8.2 Forensics Bucket

Rejected files are **moved** (not deleted) to a forensics bucket for 30 days:

```
┌──────────────────────────────────────────────────────────────────┐
│   Forensics Bucket (docs-forensics)                                │
│                                                                    │
│   IAM: ONLY security-team role can GetObject                       │
│        ONLY validation workers can PutObject (move from quarantine)│
│                                                                    │
│   Object key: {rejection_date}/{gate}/{reason}/{tenant}/{doc_id}   │
│                                                                    │
│   Lifecycle: delete after 30 days                                  │
│                                                                    │
│   Object tags attached at rejection time:                          │
│   ├── rejection_reason                                             │
│   ├── gate                                                         │
│   ├── scanner_verdicts (JSON blob of all engine outputs)           │
│   ├── tenant_id                                                    │
│   ├── declared_type, detected_type                                 │
│   ├── sha256, size_bytes                                           │
│   └── correlation_id (for log cross-reference)                     │
│                                                                    │
│   Purposes:                                                         │
│   • Security team can analyze malware samples for threat intel     │
│   • Debug false positives (tenant reports "my valid file was       │
│     rejected") — retrieve the exact bytes that were rejected       │
│   • Compliance evidence (demonstrate that we DO block malware)     │
│   • Feed into YARA rule development (write rules for novel samples)│
│                                                                    │
│   Safety: Forensics bucket objects are NEVER:                      │
│   • Processed by any pipeline component                            │
│   • Served to any tenant (not even the uploader)                   │
│   • Downloaded except by security team on air-gapped workstations  │
│   • Replicated cross-region (limit blast radius)                   │
└──────────────────────────────────────────────────────────────────┘
```

### C.8.3 Rejection Rate Monitoring

```
┌──────────────────────────────────────────────────────────────────┐
│   Validation Observability                                          │
│                                                                    │
│   METRICS (Prometheus):                                            │
│   validation_processed_total{gate, outcome, tenant_tier}           │
│   validation_rejection_total{gate, reason, tenant_tier}            │
│   validation_gate_duration_seconds{gate} (histogram)               │
│   validation_sandbox_kills_total{format, tenant_id}                │
│   validation_scanner_signature_age_seconds{engine}                 │
│                                                                    │
│   ALERTS:                                                          │
│   ┌────────────────────────────────────────────────────────────┐  │
│   │  Condition                      │  Severity  │  Action     │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Malware detection rate > 0.1%  │  P2        │  Notify sec │  │
│   │  over 1h (baseline: ~0.001%)    │            │  team       │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Single tenant malware rate     │  P2        │  Auto-      │  │
│   │  > 10% over 1h                  │            │  throttle   │  │
│   │                                 │            │  tenant +   │  │
│   │                                 │            │  sec review │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Sandbox kill rate > 1% globally│  P1        │  Page       │  │
│   │                                 │            │  on-call +  │  │
│   │                                 │            │  sec team   │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Any scanner timeout rate > 5%  │  P2        │  Scale up   │  │
│   │                                 │            │  scanner    │  │
│   │                                 │            │  pods       │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Signature DB age > 24h         │  P2        │  Fix        │  │
│   │                                 │            │  freshclam  │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Signature DB age > 48h         │  P1        │  Fail-closed│  │
│   │                                 │            │  Gate 2     │  │
│   ├─────────────────────────────────┼────────────┼─────────────┤  │
│   │  Gate 0 rejection rate > 5%     │  P3        │  Likely SDK │  │
│   │  (integrity failures)           │            │  bug — warn │  │
│   │                                 │            │  eng team   │  │
│   └────────────────────────────────────────────────────────────┘  │
│                                                                    │
│   DASHBOARD:                                                       │
│   • Sankey diagram: upload → gate 0 → gate 1 → gate 2 → gate 3    │
│     → gate 4 → trusted, with drop-off at each stage               │
│   • Per-tenant rejection reason breakdown (for support tickets)    │
│   • Signature freshness gauge per engine                           │
│   • Sandbox resource utilization (approaching limit?)              │
└──────────────────────────────────────────────────────────────────┘
```

---

## C.9 Scaling the Validation Subsystem

### C.9.1 Gate-Specific Scaling

Each gate has different compute characteristics and pass rates, so they scale independently:

```
┌──────────────────────────────────────────────────────────────────┐
│   Per-Gate Scaling Characteristics                                 │
│                                                                    │
│  Gate │ Pass   │ Latency │ Per-Doc   │ Pods at  │ Autoscale      │
│       │ Rate   │ p50     │ Resources │ Peak(10K │ Trigger        │
│       │        │         │           │ docs/min)│                │
│  ─────┼────────┼─────────┼───────────┼──────────┼────────────────│
│   0   │ 99.8%  │ 40ms    │ 32KB RAM  │ ~10      │ Queue depth>100│
│       │        │         │ 0.25vCPU  │          │                │
│  ─────┼────────┼─────────┼───────────┼──────────┼────────────────│
│   1   │ 99.5%  │ 100ms   │ 64KB RAM  │ ~20      │ Queue depth>100│
│       │        │         │ 0.25vCPU  │          │                │
│  ─────┼────────┼─────────┼───────────┼──────────┼────────────────│
│   2   │ 99.99% │ 8s      │ 2GB RAM   │ ~140     │ Queue depth>50 │
│       │ (after │ (for 1GB│ (ClamAV   │ (CPU     │ (lower — slow  │
│       │  0+1)  │  doc)   │  sig DB)  │  heavy)  │  gate)         │
│  ─────┼────────┼─────────┼───────────┼──────────┼────────────────│
│   3   │ 99.9%  │ 15s     │ 512MB RAM │ ~250     │ Queue depth>50 │
│       │        │ (sandbox│ (capped)  │ (sandbox │                │
│       │        │  + parse)│          │  heavy)  │                │
│  ─────┼────────┼─────────┼───────────┼──────────┼────────────────│
│   4   │ 99%    │ 45s     │ 1GB RAM   │ ~50      │ Queue depth>20 │
│       │ (CDR   │ (render │ + optional│ (enterprise
│       │  opt-in│  + rebuild)│ GPU    │  only)   │                │
│       │  only) │         │           │          │                │
│                                                                    │
│   Key insight: Gate 2+3 are the bottleneck and need the most       │
│   pods. Gates 0+1 are fast filters that cheaply discard garbage    │
│   before it reaches the expensive gates.                           │
│                                                                    │
│   Total validation workers at 10K docs/min peak: ~470 pods         │
│   (most are small: Gate 0/1 pods are 0.25 vCPU + 256MB)            │
└──────────────────────────────────────────────────────────────────┘
```

### C.9.2 ClamAV Signature Distribution at Scale

ClamAV's signature database is ~200MB and updated hourly. With 140 Gate 2 pods, naive updates would download 200MB × 140 = 28GB/hour from the ClamAV mirror. Instead:

```
┌──────────────────────────────────────────────────────────────────┐
│   Signature Distribution Architecture                               │
│                                                                    │
│   ┌──────────────────────┐                                         │
│   │  ClamAV Public Mirror │                                         │
│   └──────────┬───────────┘                                         │
│              │  Hourly pull (200MB)                                 │
│              ▼                                                      │
│   ┌──────────────────────┐                                         │
│   │  freshclam-mirror Pod │  (single pod, or DaemonSet leader)      │
│   │  Downloads to ──────────► S3 bucket: validation-signatures/     │
│   └──────────────────────┘      {main.cvd, daily.cvd, bytecode.cvd} │
│                                                                    │
│              ┌────────────────────────────────────────┐             │
│              │                                        │             │
│              ▼                                        ▼             │
│   ┌──────────────────────┐               ┌──────────────────────┐  │
│   │  Gate 2 Pod #1        │               │  Gate 2 Pod #N        │  │
│   │                       │               │                       │  │
│   │  Init container:      │               │  Init container:      │  │
│   │  Download from S3     │               │  Download from S3     │  │
│   │  (intra-VPC, fast,    │               │                       │  │
│   │   no egress cost)     │               │                       │  │
│   │                       │               │                       │  │
│   │  Sidecar: watch S3    │               │  Sidecar: watch S3    │  │
│   │  for updates, download │              │  for updates, download │  │
│   │  and SIGHUP clamd     │               │  and SIGHUP clamd     │  │
│   │  (hot reload, no pod  │               │                       │  │
│   │   restart)            │               │                       │  │
│   └──────────────────────┘               └──────────────────────┘  │
│                                                                    │
│   Result: 1× 200MB egress from ClamAV mirror per hour,             │
│   regardless of pod count. Pod-to-S3 is intra-VPC (free, fast).    │
└──────────────────────────────────────────────────────────────────┘
```

---

## C.10 Failure Modes & Mitigations

| Failure | Impact | Mitigation |
|---|---|---|
| **ClamAV daemon crash** | Gate 2 cannot scan | clamd runs with supervisord auto-restart. Pod liveness probe checks clamd health. Failed pod replaced by K8s. In-flight scans retry on replacement pod via queue. |
| **All scanner engines down** (e.g., bad signature update) | Gate 2 blocks all traffic (fail closed) | P1 alert fires. Rollback signatures to last-known-good from S3 versioned bucket. Manual override switch (FAIL-OPEN) exists but requires two-person approval — accepting the security risk consciously. |
| **Sandbox runtime (gVisor/Firecracker) crash** | Gate 3 cannot parse | Same pod-level recovery as clamd. Queue visibility timeout ensures document re-processed. If sandbox crashes 3× on same document → DLQ (poison message). |
| **Signature database corruption** | False positives or missed detections | S3 object integrity (checksums on download). Signature DB validated on load by clamd. Corrupt DB → clamd refuses to start → pod unhealthy → no traffic routed. |
| **Forensics bucket fills** (attack floods with rejections) | S3 storage cost spike | Per-tenant rejection rate limit: if tenant exceeds 100 rejections/hour, subsequent rejections are logged (metrics) but NOT moved to forensics (just deleted from quarantine). |
| **False positive from AV engine** | Legitimate document rejected | Tenant can appeal via dashboard. Security team retrieves file from forensics bucket, analyzes on air-gapped workstation, whitelists file hash if clean. Hash whitelist checked BEFORE Gate 2 on re-upload. |
| **Zero-day parser exploit bypasses sandbox** | Potential container escape | Defense in depth: sandbox runs as non-root in a restricted pod. Pod security policy blocks privilege escalation. Node-level eBPF monitoring (Falco) detects anomalous syscalls and kills + alerts. Even with full node compromise, validation nodes are in a separate node pool with no IAM permissions for trusted bucket writes (principle of least privilege). |

---

## C.11 Cost Estimate (Validation Subsystem)

| Component | Sizing | Monthly Cost (us-east-1) |
|---|---|---|
| Gate 0/1 workers | 30 × t3.small pods (0.25 vCPU, 256MB) | ~$180 |
| Gate 2 (ClamAV) workers | 140 × c6i.large (2 vCPU, 4GB), spot | ~$2,400 (spot) |
| Commercial AV licensing (ICAP) | Per-scan pricing, ~10K/min peak | ~$3,000 (vendor-dependent) |
| Gate 3 (sandbox) workers | 250 × c6i.large, spot | ~$4,300 (spot) |
| Gate 4 (CDR) workers | 50 × c6i.xlarge (Enterprise only) | ~$1,700 (spot) |
| S3 quarantine bucket | ~10TB avg (7-day retention, 10K/min × 500MB × 10 min avg residency) | ~$230 |
| S3 forensics bucket | ~500GB (30-day, <0.5% rejection rate) | ~$12 |
| Signature distribution (S3 + egress) | Minimal | ~$5 |
| **Total** | | **~$11,800/month** |

Per-document validation cost: ~$0.00009 (~0.009 cents).

**Cost trade-off analysis:** Removing the commercial AV engine saves ~$3K/month but reduces detection rate from ~92% to ~60%. Removing CDR saves ~$1.7K/month and is acceptable for non-regulated tenants. Gate 2+3 on spot instances is safe because the work is queue-driven and idempotent — spot interruption just requeues the document.

---

## C.12 Key Design Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| **Sequential gates** (not parallel) | Cheap checks filter out garbage before expensive checks run | Slightly higher p99 latency for clean files (they go through all gates) |
| **Quarantine → trusted bucket copy** (not in-place tag) | IAM enforces "trusted" means "scanned" — impossible for code bug to leak unscanned file to ML | 2× S3 storage for file's quarantine residency (~10 min avg) |
| **Fail-closed on scanner timeout** | A timed-out scanner might have been about to report malware | Availability impact during scanner outages — mitigated by aggressive alerting and auto-recovery |
| **gVisor/Firecracker for parsing** (not raw container) | Parsers are the highest-risk code path; kernel isolation prevents container escape | ~100ms cold-start overhead per parse; higher infrastructure complexity |
| **Multi-engine AV** (not single) | Complementary signature coverage; no single vendor dependency | Higher cost (licensing + compute for parallel scans) |
| **CDR as opt-in** (not mandatory) | CDR is lossy (destroys active content) — not all customers want this | Non-CDR tenants have residual risk from unknown parser exploits |
| **Sandbox kills treated as attacks** | Genuine documents don't trigger resource limits | Potential false positives on legitimately complex documents — mitigated by generous limits (60s CPU, 512MB RAM) |
| **Rejected files → forensics bucket** (not deleted) | Enables threat intel, false-positive debugging, compliance evidence | Storage cost (minimal); requires strict IAM to prevent misuse |
| **Detected type authoritative** (ignore declared) | Declared type is attacker-controlled; magic bytes are not | Rare false positives where magic bytes are ambiguous (mitigated by multi-point detection) |

---

## C.13 Summary

The validation subsystem applies five layers of defense before any uploaded file reaches the ML pipeline:

| Gate | Defends Against | Technique | Enforces |
|---|---|---|---|
| **0 — Integrity** | Transport corruption, truncation | SHA-256 + size verification, no parsing | File arrived intact |
| **1 — Type** | Format masquerade, polyglots, executables | Multi-point magic byte detection, no parsing | File is what it claims to be, and that type is allowed |
| **2 — Malware** | Known malware, document exploits | Multi-engine AV + YARA + hash feed, streaming | File doesn't match known-bad patterns |
| **3 — Structure** | Zip bombs, parser exploits, dangerous features, resource exhaustion | Sandboxed format-specific parsing with hard limits | File structure is valid and contains no dangerous features |
| **4 — CDR** | Unknown exploits, steganography, zero-days | Full decode → re-encode cycle | File's byte structure is entirely under our control |

**Isolation guarantees:**
- Unvalidated files live only in the quarantine bucket, accessible only to validation workers (IAM-enforced).
- Parsing happens only inside gVisor/Firecracker sandboxes with no network, no fork, hard resource limits.
- Validation nodes are a separate K8s node pool with no IAM permissions to write to trusted storage.
- Rejected files go to a forensics bucket accessible only to the security team.

**Operational guarantees:**
- Fail-closed: any validation component failure blocks documents, never bypasses checks.
- Sandbox kills are treated as security signals, not transient errors, and trigger tenant throttling.
- All rejections are explainable (structured reason codes) and actionable (remediation hints).
- Cost scales linearly with upload volume (~$0.00009/doc), dominated by AV scanning compute.

---

# Appendix D: Information Extraction & Structured Data Subsystem

This appendix is a standalone deep-dive into **Stage 3 (Extraction & Storage)** of the processing pipeline. It expands Section 3.3 and the aggregation step in Appendix B.5 into a complete architecture. The extraction subsystem is the bridge between **raw ML outputs** (NER spans, OCR text, layout regions, classification labels) and **structured, queryable, schema-conformant data** that customers consume via API.

---

## D.1 Problem Statement & Requirements

### D.1.1 What Extraction Actually Does

The ML pipeline (Appendix B) produces **raw artifacts** — they are model outputs, not business objects:

```
ML Output (raw, from Appendix B Stage 4):
  s3://.../doc/pages/0003/nlp_output.json
  {
    "entities": [
      {"text": "ACME Corp", "label": "ORG", "start": 142, "end": 151, "confidence": 0.94},
      {"text": "Jan 14 2026", "label": "DATE", "start": 200, "end": 211, "confidence": 0.89},
      {"text": "$4,250.00", "label": "MONEY", "start": 340, "end": 349, "confidence": 0.97}
    ],
    "classification": {"label": "invoice", "confidence": 0.91}
  }

  s3://.../doc/pages/0003/layout_output.json
  {
    "regions": [
      {"type": "table", "bbox": [100,400,500,700], "cells": [[...]]},
      {"type": "header", "bbox": [50,50,550,100], "text": "INVOICE #2024-0892"}
    ]
  }
```

Extraction transforms this into **what the customer actually wants**:

```
Extracted Output (structured, schema-mapped):
  {
    "document_type": "invoice",
    "invoice_number": "2024-0892",
    "vendor": {
      "name": "ACME Corp",
      "normalized_id": "vendor_7f3a..."   ← linked to customer's vendor registry
    },
    "issue_date": "2026-01-14",            ← ISO-8601, parsed from "Jan 14 2026"
    "total_amount": {
      "value": 4250.00,
      "currency": "USD"                    ← inferred from locale + "$"
    },
    "line_items": [                        ← parsed from table layout region
      {"description": "Consulting", "qty": 10, "unit_price": 425.00}
    ],
    "confidence_summary": {
      "overall": 0.88,
      "fields_below_threshold": ["issue_date"]   ← 0.89 < tenant's 0.90 threshold
    }
  }
```

The gap between these two representations is **enormous** and is where most customer-visible value is created.

### D.1.2 Functional Requirements

| # | Requirement | Detail |
|---|---|---|
| F1 | **Schema mapping** | Map raw NER labels (`ORG`, `MONEY`, `DATE`) to tenant-defined business fields (`vendor.name`, `total_amount`, `issue_date`) |
| F2 | **Multi-page aggregation** | Merge per-page outputs into document-level result. A single invoice spans multiple pages; the total appears once, line items span pages. |
| F3 | **Cross-page entity resolution** | Same entity mentioned on pages 1 and 5 ("ACME Corp" header, "ACME" footer) → recognize as one entity, not two |
| F4 | **Value normalization** | "Jan 14 2026" → ISO date. "$4,250.00" → `{value: 4250.00, currency: "USD"}`. "ten" → `10`. |
| F5 | **Confidence propagation** | Every extracted field carries a confidence score derived from underlying ML confidences + normalization certainty |
| F6 | **Tenant-defined schemas** | Tenants upload JSON Schema defining their expected output structure. Extraction produces output conforming to that schema. |
| F7 | **Business rule validation** | Post-extraction validation: `line_items.sum() == total_amount`, `issue_date < due_date`. Tenant-configurable. |
| F8 | **Persistent storage** | Extracted data written to PostgreSQL (structured fields) + S3 (full JSON blob) + Elasticsearch (full-text search) |
| F9 | **Human review integration** | Low-confidence extractions flagged for tenant's review queue. Reviewer corrections feed back to improve future extraction. |
| F10 | **Versioned output** | If document is reprocessed (new ML model, updated schema), store new version without destroying prior extraction |

### D.1.3 Non-Functional Requirements

| # | Requirement | Target |
|---|---|---|
| N1 | **Latency** | p95 extraction latency < 30s for 100-page document (from ML completion to result persisted) |
| N2 | **Throughput** | 170 docs/sec at peak (matches ML output rate) |
| N3 | **Correctness** | 100% deterministic: same ML inputs + same schema → identical extraction output (no model inference in this stage) |
| N4 | **Idempotency** | Re-running extraction on a completed document produces identical output (no duplicate DB rows) |
| N5 | **Atomicity** | Either all outputs (PostgreSQL + S3 + Elasticsearch + webhook event) are committed, or none are |
| N6 | **Tenant isolation** | Schema and business rule evaluation cannot leak data cross-tenant or consume unbounded compute |

### D.1.4 Why This is Harder Than it Looks

```
┌──────────────────────────────────────────────────────────────────┐
│              The Extraction Gap                                    │
│                                                                    │
│  Challenge 1: One-to-many NER label → field mappings               │
│  ─────────────────────────────────────────────────                 │
│  NER finds 3 MONEY entities on page 1 of an invoice:               │
│    $4,250.00  $425.00  $3,825.00                                   │
│  Which is "total_amount"? Which is "subtotal"? Which is "tax"?     │
│  → Need spatial reasoning (layout position) + domain rules         │
│    (total is usually largest and near the bottom).                 │
│                                                                    │
│  Challenge 2: Cross-page state                                     │
│  ─────────────────────────────────────────────                     │
│  Page 1: "Invoice from ACME Corp"                                  │
│  Page 2: "... continued ... Subtotal: $3,825"                      │
│  Page 3: "Total due to ACME: $4,250"                               │
│  → "ACME" on page 3 must link to "ACME Corp" on page 1             │
│  → Line items on pages 1-2 must sum correctly vs total on page 3   │
│  → Pages were processed in parallel by different workers           │
│                                                                    │
│  Challenge 3: Normalization ambiguity                              │
│  ─────────────────────────────────────────────                     │
│  Date "01/02/2026" — is that Jan 2 (US) or Feb 1 (EU)?             │
│  Amount "1.250,00" — is that 1250.00 (EU) or 1.25 (US)?            │
│  → Need document-level locale inference + tenant hints             │
│                                                                    │
│  Challenge 4: Schema evolution without reprocessing                │
│  ─────────────────────────────────────────────                     │
│  Tenant changes their schema: adds "payment_terms" field.          │
│  They have 500K historical documents. Do we reprocess all of them? │
│  → Need lazy re-extraction from cached ML outputs (no re-OCR).     │
│                                                                    │
│  Challenge 5: Atomic multi-store write                             │
│  ─────────────────────────────────────────────                     │
│  Result must land in PostgreSQL, S3, Elasticsearch, and outbox     │
│  (for webhook). Three of those are non-transactional. If the        │
│  worker crashes after PostgreSQL commit but before ES index,       │
│  the document is "complete" but not searchable. → Outbox pattern   │
│  extended to all downstream writes.                                │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.2 High-Level Extraction Pipeline Architecture

```
┌────────────────────────────────────────────────────────────────────────────────┐
│                   Information Extraction Subsystem                              │
│                                                                                │
│  Trigger: Temporal workflow reaches "all pages ML-complete" (from Appendix B)   │
│           │                                                                    │
│           ▼                                                                    │
│  ┌──────────────────────────────────────────────────────────────────────────┐ │
│  │  STAGE E1: Page Output Collection (Streaming Aggregation)                 │ │
│  │                                                                            │ │
│  │   Input: manifest (page_count, per-page S3 paths)                          │ │
│  │   ┌────────────────────┐    ┌────────────────────────────────────┐        │ │
│  │   │  Parallel S3 reads │───►│  Streaming merge-sort               │        │ │
│  │   │  (50 concurrent)   │    │  (by page number)                   │        │ │
│  │   │                    │    │                                     │        │ │
│  │   │  Per page:          │    │  Emits: merged per-page artifact    │        │ │
│  │   │  - ocr_output.json │    │  {page_num, text, entities,        │        │ │
│  │   │  - layout_output   │    │   layout_regions, classifications} │        │ │
│  │   │  - nlp_output.json │    │                                     │        │ │
│  │   └────────────────────┘    │  Never holds all pages in memory    │        │ │
│  │                             │  simultaneously.                    │        │ │
│  │                             └────────────────────────────────────┘        │ │
│  │   Memory: O(concurrency × avg_page_output_size) ≈ 50 × 100KB = 5MB        │ │
│  └──────────────────────────────────────┬──────────────────────────────────┘ │
│                                          │                                    │
│  ┌───────────────────────────────────────▼──────────────────────────────────┐ │
│  │  STAGE E2: Cross-Page Entity Resolution & Coreference                     │ │
│  │                                                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  Entity Clustering                                                │   │ │
│  │   │                                                                    │   │ │
│  │   │  Build entity graph: nodes = (entity_text, entity_type, page,      │   │ │
│  │   │  position). Edges = similarity (string, type, spatial proximity).  │   │ │
│  │   │                                                                    │   │ │
│  │   │  Cluster: connected components with similarity > threshold.        │   │ │
│  │   │  Each cluster → one canonical entity.                              │   │ │
│  │   │                                                                    │   │ │
│  │   │  Example:                                                           │   │ │
│  │   │    Cluster 1: ["ACME Corp" p1, "ACME" p3, "Acme Corp." p5]         │   │ │
│  │   │    → canonical: {text: "ACME Corp", type: ORG, pages: [1,3,5],     │   │ │
│  │   │                  mentions: 3, canonical_confidence: 0.92}          │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                                                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  Table Reconstruction                                             │   │ │
│  │   │                                                                    │   │ │
│  │   │  Tables that span pages: detect "continued" markers, align         │   │ │
│  │   │  columns across page breaks, merge into single logical table.      │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                                                                            │ │
│  │   Output: document-level entity set + document-level table set            │ │
│  └──────────────────────────────────────┬──────────────────────────────────┘ │
│                                          │                                    │
│  ┌───────────────────────────────────────▼──────────────────────────────────┐ │
│  │  STAGE E3: Schema Mapping & Field Assignment                              │ │
│  │                                                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  Schema Resolver                                                  │   │ │
│  │   │                                                                    │   │ │
│  │   │  1. Load tenant's extraction schema (cached in Redis, source of    │   │ │
│  │   │     truth in PostgreSQL)                                           │   │ │
│  │   │  2. Load document-type-specific mapping rules                      │   │ │
│  │   │     (e.g., "if classification=invoice, use invoice_schema_v3")    │   │ │
│  │   │  3. For each schema field, run its binding expression against      │   │ │
│  │   │     the entity set                                                 │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                                                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  Field Binding Engine (see §D.4 for DSL)                          │   │ │
│  │   │                                                                    │   │ │
│  │   │  For field "total_amount":                                          │   │ │
│  │   │    binding: SELECT entity                                           │   │ │
│  │   │             WHERE type == MONEY                                     │   │ │
│  │   │               AND spatial.in_region(layout.type == "footer")        │   │ │
│  │   │               AND text.matches(/^total/i)                           │   │ │
│  │   │             ORDER BY confidence DESC                                │   │ │
│  │   │             LIMIT 1                                                 │   │ │
│  │   │    → returns best-matching entity or NULL                           │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                                                                            │ │
│  │   Output: {field_name → (raw_entity | NULL, binding_confidence)}          │ │
│  └──────────────────────────────────────┬──────────────────────────────────┘ │
│                                          │                                    │
│  ┌───────────────────────────────────────▼──────────────────────────────────┐ │
│  │  STAGE E4: Value Normalization                                            │ │
│  │                                                                            │ │
│  │   ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌───────────────┐  │ │
│  │   │ Date         │  │ Money        │  │ Number       │  │ String        │  │ │
│  │   │ Normalizer   │  │ Normalizer   │  │ Normalizer   │  │ Normalizer    │  │ │
│  │   │              │  │              │  │              │  │               │  │ │
│  │   │ 40+ formats  │  │ Currency     │  │ Words-to-num │  │ Casing        │  │ │
│  │   │ → ISO 8601   │  │ detection    │  │ ("ten"→10)   │  │ Whitespace    │  │ │
│  │   │ Locale-aware │  │ Decimal/     │  │ Unit strip   │  │ Unicode NFC   │  │ │
│  │   │ (01/02 ambig)│  │ thousand sep │  │ ("10 units") │  │ Typo tolerance│  │ │
│  │   └─────────────┘  └─────────────┘  └─────────────┘  └───────────────┘  │ │
│  │                                                                            │ │
│  │   Each normalizer returns: {normalized_value, normalization_confidence}   │ │
│  │   Ambiguous cases (01/02 date): return all interpretations, ranked        │ │
│  └──────────────────────────────────────┬──────────────────────────────────┘ │
│                                          │                                    │
│  ┌───────────────────────────────────────▼──────────────────────────────────┐ │
│  │  STAGE E5: Business Rule Validation                                       │ │
│  │                                                                            │ │
│  │   Tenant-defined rules (sandboxed expression language — §D.5):             │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  rule: line_items[*].amount.sum() == total_amount                  │   │ │
│  │   │  rule: issue_date < due_date                                       │   │ │
│  │   │  rule: invoice_number.matches(/^INV-\d{4}-\d{6}$/)                │   │ │
│  │   │  rule: vendor.name IN tenant.approved_vendors  (registry lookup)  │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                                                                            │ │
│  │   Rule failure does NOT reject the document — it adds validation           │ │
│  │   warnings and drops overall confidence.                                   │ │
│  │   Output: {validation_results: [{rule, passed, message}], adjusted_conf}  │ │
│  └──────────────────────────────────────┬──────────────────────────────────┘ │
│                                          │                                    │
│  ┌───────────────────────────────────────▼──────────────────────────────────┐ │
│  │  STAGE E6: Transactional Persistence (Multi-Store Atomic Write)           │ │
│  │                                                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  PostgreSQL transaction:                                          │   │ │
│  │   │    INSERT INTO extractions (...)                                   │   │ │
│  │   │    INSERT INTO extracted_fields (...)  ← one row per field         │   │ │
│  │   │    INSERT INTO extraction_outbox (...)  ← triggers async fan-out   │   │ │
│  │   │    UPDATE documents SET status = 'COMPLETED'                       │   │ │
│  │   │  COMMIT  (all or nothing)                                          │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  │                              │                                            │ │
│  │                              ▼                                            │ │
│  │   ┌──────────────────────────────────────────────────────────────────┐   │ │
│  │   │  Outbox Relay (async, separate worker):                           │   │ │
│  │   │    → Write full JSON blob to S3                                    │   │ │
│  │   │    → Index in Elasticsearch                                        │   │ │
│  │   │    → Publish completion event to Kafka (→ webhook, Appendix A)     │   │ │
│  │   │    → Mark outbox row as processed                                  │   │ │
│  │   │                                                                    │   │ │
│  │   │  If relay crashes: outbox row remains, re-processed on restart     │   │ │
│  │   │  (idempotent: S3 PUT, ES upsert, Kafka with idempotency key)       │   │ │
│  │   └──────────────────────────────────────────────────────────────────┘   │ │
│  └───────────────────────────────────────────────────────────────────────────┘ │
│                                                                                │
│  ┌───────────────────────────────────────────────────────────────────────────┐ │
│  │  SIDE PATH: Low-Confidence Review Queue (see §D.8)                         │ │
│  │                                                                            │ │
│  │  If overall_confidence < tenant.review_threshold:                           │ │
│  │    → INSERT INTO review_queue (frozen extraction snapshot)                 │ │
│  │    → Webhook event: document.review_required                               │ │
│  │    → Tenant UI shows extraction with editable fields + original image       │ │
│  │    → Reviewer corrections applied → re-validate → re-persist (v2)           │ │
│  │    → Corrections logged for future model fine-tuning                       │ │
│  └───────────────────────────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────────────────────────┘
```

### D.2.1 Why Extraction is Deterministic (No ML Inference)

All machine learning inference happens in the ML pipeline (Appendix B). The extraction subsystem runs **only deterministic algorithms** — string matching, regular expressions, graph clustering with fixed thresholds, rule evaluation. This has three critical benefits:

| Property | Benefit |
|---|---|
| **Reproducibility** | Same inputs → same outputs, every time. Auditors can verify extraction logic. Tests don't flake. |
| **Lazy re-extraction** | When a tenant updates their schema, we re-run extraction (cheap, deterministic, CPU-only) without re-running OCR/NER (expensive, GPU). The ML outputs are cached in S3. |
| **Debuggability** | When extraction produces an unexpected result, the exact code path is reproducible. No "the model was having a bad day" explanations. |

If a tenant needs ML-based field assignment (e.g., "which of these 5 MONEY entities is the total? ask an LLM"), that happens in the ML pipeline as a **custom model**, and its output is consumed by extraction like any other NER output.

---

## D.3 Extraction Schema System

The extraction schema is how tenants tell the platform what structured output they expect from their documents.

### D.3.1 Schema Definition Model

```
┌──────────────────────────────────────────────────────────────────┐
│                Tenant Extraction Schema                            │
│                                                                    │
│  Stored: PostgreSQL (source of truth) + Redis (cache, 1h TTL)      │
│  Format: Extended JSON Schema + field bindings                     │
│  Versioned: Immutable once used. New version on change.            │
│                                                                    │
│  Schema components:                                                │
│  ┌──────────────────────────────────────────────────────────┐     │
│  │  1. Output Structure (JSON Schema)                        │     │
│  │     Defines the shape of the extracted JSON: field names,  │     │
│  │     types, required vs optional, nested objects, arrays.   │     │
│  │                                                            │     │
│  │  2. Field Bindings                                        │     │
│  │     For each field, a binding expression (§D.4 DSL) that   │     │
│  │     selects the source entity/entities from ML outputs.    │     │
│  │                                                            │     │
│  │  3. Normalizers                                           │     │
│  │     Per-field normalization config: date format hints,     │     │
│  │     currency defaults, locale.                             │     │
│  │                                                            │     │
│  │  4. Validation Rules                                      │     │
│  │     Cross-field business logic (§D.5).                     │     │
│  │                                                            │     │
│  │  5. Confidence Thresholds                                 │     │
│  │     Per-field minimum confidence. Below → field = null,    │     │
│  │     added to fields_requiring_review.                      │     │
│  └──────────────────────────────────────────────────────────┘     │
└──────────────────────────────────────────────────────────────────┘
```

### D.3.2 Schema Definition Example

```yaml
# tenant_123/schemas/invoice_v3.yaml
schema_id: invoice_v3
applies_when:
  classification.label: invoice
  classification.confidence: ">= 0.80"

output:
  type: object
  properties:
    invoice_number:
      type: string
      required: true
      binding: |
        SELECT text FROM entities
        WHERE type == "INVOICE_ID"
           OR (type == "ALPHANUM" AND spatial.near(keywords=["invoice #", "inv no"]))
        ORDER BY confidence DESC
        LIMIT 1
      normalize:
        type: string
        strip_prefix: ["INV-", "#", "Invoice "]
        uppercase: true
      min_confidence: 0.85

    vendor:
      type: object
      properties:
        name:
          type: string
          binding: |
            SELECT canonical.text FROM entity_clusters
            WHERE type == "ORG"
              AND spatial.in_region(page=1, region_type="header")
            LIMIT 1
          normalize:
            type: string
            registry_lookup: vendors  # resolve against tenant's vendor table
        tax_id:
          type: string
          binding: SELECT text WHERE type == "TAX_ID" LIMIT 1

    issue_date:
      type: string
      format: date
      binding: |
        SELECT text FROM entities
        WHERE type == "DATE"
          AND spatial.before(field="due_date")   # spatial ordering heuristic
        ORDER BY page ASC, position.y ASC
        LIMIT 1
      normalize:
        type: date
        locale_hint: "en-US"    # resolves 01/02 → Jan 2
        output_format: "iso8601"
      min_confidence: 0.80

    total_amount:
      type: object
      properties:
        value: {type: number}
        currency: {type: string}
      binding: |
        SELECT text FROM entities
        WHERE type == "MONEY"
          AND (spatial.near(keywords=["total", "amount due", "balance"])
               OR spatial.in_region(region_type="footer"))
        ORDER BY
          spatial.page DESC,                  # totals appear late
          spatial.distance_to_keyword("total") ASC,
          confidence DESC
        LIMIT 1
      normalize:
        type: money
        default_currency: "USD"
      min_confidence: 0.90

    line_items:
      type: array
      items:
        type: object
        properties:
          description: {type: string}
          quantity: {type: number}
          unit_price: {type: number}
          amount: {type: number}
      binding: |
        SELECT table.rows FROM tables
        WHERE table.has_columns(["description", "qty", "price"])
           OR table.row_count > 3  # heuristic fallback
        MAP COLUMNS (
          description ← column[header~="desc|item"],
          quantity    ← column[header~="qty|quantity"]::number,
          unit_price  ← column[header~="price|rate"]::money.value,
          amount      ← column[header~="amount|total"]::money.value
        )

  validation_rules:
    - id: line_items_sum
      expression: abs(line_items[*].amount.sum() - total_amount.value) < 0.01
      severity: warning      # warning = lower confidence, error = reject
      message: "Line items do not sum to total"

    - id: date_ordering
      expression: issue_date <= due_date
      severity: warning

    - id: invoice_number_format
      expression: invoice_number.matches("^[A-Z0-9-]{4,20}$")
      severity: info

  confidence:
    review_threshold: 0.75   # below → route to human review queue
    aggregation: weighted_min  # overall = min of required field confidences,
                               # weighted by field importance
```

### D.3.3 Schema Storage and Versioning

```sql
CREATE TABLE extraction_schemas (
    schema_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    name            VARCHAR(64) NOT NULL,      -- "invoice", "contract", etc.
    version         INTEGER NOT NULL,
    definition      JSONB NOT NULL,            -- the full schema (structure above)
    compiled        BYTEA,                     -- precompiled binding expressions (see D.4)

    status          VARCHAR(16) NOT NULL,      -- draft / active / deprecated
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    activated_at    TIMESTAMPTZ,
    deprecated_at   TIMESTAMPTZ,

    -- Immutability: once a schema version is used by ANY extraction,
    -- it cannot be modified. Edits create a new version.
    first_used_at   TIMESTAMPTZ,
    CONSTRAINT immutable_when_used CHECK (
        first_used_at IS NULL OR (
            definition = (SELECT definition FROM extraction_schemas old
                          WHERE old.schema_id = extraction_schemas.schema_id)
        )
    ),  -- enforced by trigger, shown here conceptually

    UNIQUE (tenant_id, name, version)
);

CREATE INDEX idx_schemas_active ON extraction_schemas (tenant_id, name)
    WHERE status = 'active';

-- Redis cache:
--   Key:   schema:{tenant_id}:{name}:active
--   Value: serialized compiled schema
--   TTL:   1 hour
--   Invalidation: on schema version activation, explicit DEL
```

**Why immutable versions:** An extraction result must be reproducible. If we store "this document was extracted with `invoice_v3`" and someone later edits `invoice_v3`, the stored result no longer matches what the schema would produce. Immutability makes the `(document_id, schema_id)` pair a stable, auditable record.

### D.3.4 Schema Resolution at Extraction Time

```
┌──────────────────────────────────────────────────────────────────┐
│               Schema Selection Flow                                │
│                                                                    │
│  Input: document_id, tenant_id, ML classification result           │
│                                                                    │
│  1. Fetch tenant's active schemas from Redis                       │
│     (fallback to PostgreSQL on cache miss)                         │
│                                                                    │
│  2. Evaluate each schema's `applies_when` clause against ML         │
│     classification output:                                          │
│       invoice_v3:  classification.label == "invoice" AND           │
│                    classification.confidence >= 0.80  → MATCH       │
│       contract_v1: classification.label == "contract" → NO MATCH   │
│       generic_v1:  (no condition)                      → MATCH      │
│                                                                    │
│  3. Priority: most-specific match wins                              │
│     (explicit condition > wildcard). Ties → highest version.       │
│                                                                    │
│  4. If ZERO schemas match:                                          │
│     → Use platform default "generic" schema (extracts all entities │
│       into flat key-value structure). Always exists.               │
│                                                                    │
│  5. Freeze schema_id into extraction record BEFORE processing       │
│     → If tenant activates a new version mid-extraction, this        │
│       document still uses the version selected at start.            │
│       Reproducibility preserved.                                    │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.4 Field Binding Engine (The Extraction DSL)

Field bindings are **tenant-supplied code** that runs against ML outputs. This is the highest-risk part of the extraction subsystem: we are executing tenant-authored logic on our infrastructure. The design is **not** a general-purpose scripting language — it's a constrained query DSL with bounded complexity.

### D.4.1 DSL Design Goals

| Goal | Rationale | How Achieved |
|---|---|---|
| **Safe** | Tenant code cannot escape sandbox, consume unbounded resources, or access other tenants' data | No I/O, no loops, no recursion, no function definitions. Pure expression language. Hard evaluation timeout (100ms). |
| **Deterministic** | Same inputs → same outputs, always | No randomness, no time-of-day access, no external calls. |
| **Expressive enough** | Tenants should rarely need custom code outside the DSL | SQL-like SELECT/WHERE/ORDER BY semantics + spatial predicates + regex + registry lookups cover ~95% of use cases. |
| **Analyzable** | Platform can statically analyze bindings for cost estimation, optimization, and safety verification | AST-based compilation. Complexity bounded at compile time (no Turing-completeness). |
| **Cacheable** | Expression compilation is expensive; evaluation is cheap | Schemas compiled once on activation → bytecode cached in Redis + PostgreSQL. Extraction workers load precompiled form. |

### D.4.2 DSL Grammar (Subset)

```
binding_expr    := select_clause from_clause where_clause? order_clause? limit_clause?
                 | table_map_expr
                 | literal

select_clause   := "SELECT" projection
projection      := "text" | "canonical.text" | "table.rows" | field_path

from_clause     := "FROM" source
source          := "entities"         -- all NER entities (flat, all pages)
                 | "entity_clusters"  -- post-coreference clusters (§D.2 E2)
                 | "tables"           -- layout-detected tables
                 | "regions"          -- layout-detected regions

where_clause    := "WHERE" predicate
predicate       := comparison
                 | predicate "AND" predicate
                 | predicate "OR" predicate
                 | "NOT" predicate
                 | "(" predicate ")"

comparison      := field op value
                 | spatial_predicate
                 | text_predicate

spatial_predicate := "spatial.in_region" "(" region_spec ")"
                   | "spatial.near" "(" "keywords" "=" string_list ("," "max_distance" "=" number)? ")"
                   | "spatial.before" "(" "field" "=" field_ref ")"
                   | "spatial.page" op number

text_predicate  := "text.matches" "(" regex ")"      -- RE2 syntax only (linear-time guarantee)
                 | "text.contains" "(" string ")"

order_clause    := "ORDER BY" sort_key ("," sort_key)*
sort_key        := field_path ("ASC" | "DESC")?

limit_clause    := "LIMIT" number                     -- MAX 100, enforced

table_map_expr  := select_table "MAP COLUMNS" "(" column_binding+ ")"
column_binding  := target_name "←" "column" "[" column_selector "]" ("::" normalizer)?
```

**Deliberately NOT in the grammar:**
- No user-defined functions, no closures, no recursion
- No loops (iteration is implicit in `SELECT`, bounded by `LIMIT`)
- No arithmetic beyond comparisons (sums, products happen in validation rules, not bindings)
- No string concatenation or manipulation (only matching)
- No network, file, or external system access
- No access to other documents or other tenants' data

### D.4.3 Spatial Predicate Semantics

Spatial predicates are the key differentiator from plain NER label matching. They let tenants express "the total is the MONEY entity near the word 'total' in the footer" without any ML.

```
┌──────────────────────────────────────────────────────────────────┐
│              Spatial Reasoning Model                               │
│                                                                    │
│  Every entity has a bounding box: {page, x0, y0, x1, y1}           │
│  (from OCR output or native PDF text position)                     │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Page coordinate space (normalized 0.0 - 1.0)               │  │
│  │                                                              │  │
│  │  (0,0) ┌────────────────────────────────────────┐           │  │
│  │        │ ┌─────────────────────────────────────┐│           │  │
│  │        │ │ header region (y: 0.0-0.15)         ││           │  │
│  │        │ └─────────────────────────────────────┘│           │  │
│  │        │                                         │           │  │
│  │        │   [ORG: "ACME Corp"]  ◄── bbox         │           │  │
│  │        │   (0.1, 0.05, 0.35, 0.08)              │           │  │
│  │        │                                         │           │  │
│  │        │   body region (y: 0.15-0.85)            │           │  │
│  │        │   ┌──────────────────────────┐          │           │  │
│  │        │   │  table region             │          │           │  │
│  │        │   │  [line items here]        │          │           │  │
│  │        │   └──────────────────────────┘          │           │  │
│  │        │                                         │           │  │
│  │        │ ┌─────────────────────────────────────┐│           │  │
│  │        │ │ footer region (y: 0.85-1.0)         ││           │  │
│  │        │ │  "Total:"     [$4,250.00]           ││           │  │
│  │        │ │  ▲keyword     ▲MONEY entity         ││           │  │
│  │        │ └─────────────────────────────────────┘│           │  │
│  │        └────────────────────────────────────────┘(1,1)      │  │
│  │                                                              │  │
│  │  spatial.in_region(region_type="footer")                     │  │
│  │    → entity.bbox.y0 >= 0.85  (centroid in footer band)       │  │
│  │                                                              │  │
│  │  spatial.near(keywords=["total"], max_distance=0.05)         │  │
│  │    → find all text spans matching /total/i                   │  │
│  │    → compute Euclidean distance (normalized) from entity     │  │
│  │      centroid to nearest keyword span                        │  │
│  │    → true if min_distance <= 0.05                            │  │
│  │                                                              │  │
│  │  spatial.before(field="due_date")                            │  │
│  │    → reading-order position of THIS entity < reading-order   │  │
│  │      position of the entity bound to "due_date"               │  │
│  │    → reading order = (page ASC, y ASC, x ASC)                │  │
│  │    → Used for disambiguating issue_date vs due_date when     │  │
│  │      both are DATE entities with no nearby keywords           │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### D.4.4 Compilation and Execution

```
┌──────────────────────────────────────────────────────────────────┐
│                 Binding Lifecycle                                  │
│                                                                    │
│  SCHEMA ACTIVATION (once per schema version):                      │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  1. Parse all binding expressions → AST                      │  │
│  │  2. Static analysis:                                          │  │
│  │     - Verify all field references exist                       │  │
│  │     - Verify regex is RE2-compatible (no backtracking)        │  │
│  │     - Compute complexity score:                               │  │
│  │         score = num_predicates × num_spatial_checks           │  │
│  │               + regex_count × 5                               │  │
│  │               + sort_key_count × 2                            │  │
│  │     - REJECT if score > 1000 (prevents pathological schemas)  │  │
│  │  3. Resolve dependency order (spatial.before() creates DAG)   │  │
│  │     - REJECT if cyclic dependencies                            │  │
│  │  4. Optimize: constant folding, predicate pushdown            │  │
│  │  5. Serialize AST → bytecode blob                             │  │
│  │  6. Store compiled blob in extraction_schemas.compiled        │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  EXTRACTION TIME (per document, hot path):                         │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  1. Load precompiled bytecode from Redis (or PG on miss)     │  │
│  │  2. Build spatial index over entities (R-tree, in-memory)    │  │
│  │     — O(N log N) build, O(log N) per spatial query           │  │
│  │  3. Evaluate bindings in dependency order                    │  │
│  │  4. Per-binding hard timeout: 100ms wall clock               │  │
│  │     — timeout → field = null, confidence = 0, warning logged │  │
│  │  5. Per-schema hard timeout: 5s total across all bindings    │  │
│  │     — timeout → extraction FAILED, schema flagged for review │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### D.4.5 Why a Custom DSL Instead of JSONPath / JMESPath / CEL

| Alternative | Why Rejected |
|---|---|
| **JSONPath** | No spatial predicates. Designed for tree navigation, not entity selection. No WHERE/ORDER BY semantics. |
| **JMESPath** | Same limitations as JSONPath. No extensibility for domain-specific predicates. |
| **CEL (Common Expression Language)** | Close, but no built-in spatial reasoning. Would need heavy extension. CEL is Turing-incomplete (good) but general-purpose — tenants would build fragile string-manipulation workarounds. |
| **Lua / JavaScript sandbox** | Full scripting = full attack surface. Even with resource limits, Turing-complete languages allow DoS via algorithmic complexity (e.g., quadratic regex, hash collision attacks). Determinism hard to guarantee. |
| **SQL** | Spatial predicates awkward (`POINT(...)` in WHERE clauses). Running tenant SQL against our database is a security nightmare (injection, cross-tenant access). Would need heavy sanitization. |

The custom DSL is narrowly scoped: it is essentially "SQL SELECT over a fixed in-memory entity table with domain-specific spatial predicates." This is tractable to compile, analyze, and sandbox.

---

## D.5 Value Normalization Layer

Normalization converts raw extracted strings into typed, canonical values. It is the difference between `"Jan 14 2026"` (useless for filtering/sorting) and `"2026-01-14"` (queryable).

### D.5.1 Normalizer Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                    Normalizer Plugin Architecture                   │
│                                                                    │
│   ┌──────────────────────────────────────────────────────────┐    │
│   │  Normalizer Interface                                     │    │
│   │                                                            │    │
│   │  normalize(raw_text: str, hints: dict, doc_context: dict) │    │
│   │    → NormalizedValue {                                     │    │
│   │        value: Any,              # canonical typed value    │    │
│   │        confidence: float,       # 0.0-1.0                  │    │
│   │        alternatives: list[...], # ranked other interpret.  │    │
│   │        warnings: list[str]                                 │    │
│   │      }                                                     │    │
│   │                                                            │    │
│   │  Hints: schema-provided (locale, default_currency, format) │    │
│   │  Doc context: classification, detected locale, other       │    │
│   │               normalized fields (for cross-field inference)│    │
│   └──────────────────────────────────────────────────────────┘    │
│                                                                    │
│   Built-in normalizers (stateless, pure functions):                │
│   ┌────────────┬────────────┬────────────┬────────────┬─────────┐ │
│   │ date       │ money      │ number     │ string     │ enum    │ │
│   │ phone      │ email      │ address    │ tax_id     │ percent │ │
│   │ duration   │ url        │ boolean    │ identifier │         │ │
│   └────────────┴────────────┴────────────┴────────────┴─────────┘ │
│                                                                    │
│   Extension point: tenant-registered regex normalizers              │
│   (NOT arbitrary code — just pattern → replacement + type cast)    │
└──────────────────────────────────────────────────────────────────┘
```

### D.5.2 Date Normalizer (The Hardest One)

```
┌──────────────────────────────────────────────────────────────────┐
│              Date Normalization Pipeline                           │
│                                                                    │
│  Input: "01/02/2026"                                               │
│  Hints: {locale_hint: "en-US"}                                     │
│  Doc context: {classification: "invoice",                          │
│                detected_locale: null,                              │
│                other_fields: {due_date: "2026-02-15"}}             │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Step 1: Multi-Format Parse Attempt                          │  │
│  │                                                               │  │
│  │  Try ~40 known date formats in priority order:                │  │
│  │    ISO 8601:  2026-01-02          → unambiguous → DONE        │  │
│  │    Named mo.: Jan 2, 2026         → unambiguous → DONE        │  │
│  │    Numeric:   01/02/2026          → AMBIGUOUS → continue      │  │
│  │    Julian:    2026032             → unambiguous → DONE        │  │
│  │    ...                                                         │  │
│  │                                                               │  │
│  │  Result: [Jan 2 (US interpretation), Feb 1 (EU interpretation)]│ │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Step 2: Disambiguation (if multiple interpretations)         │  │
│  │                                                               │  │
│  │  Evidence weighting:                                          │  │
│  │  ┌─────────────────────────────┬─────────┬─────────────────┐  │  │
│  │  │ Signal                       │ Weight  │ Verdict         │  │  │
│  │  ├─────────────────────────────┼─────────┼─────────────────┤  │  │
│  │  │ Schema hint: locale=en-US   │  0.40   │ Jan 2 (MDY)     │  │  │
│  │  │ Doc locale detected (none)  │  0.00   │ —               │  │  │
│  │  │ Other dates in doc (sample  │  0.30   │ If another date │  │  │
│  │  │  5 DATE entities, check     │         │ in doc is       │  │  │
│  │  │  which interp. makes them   │         │ "13/05/2026"    │  │  │
│  │  │  consistent)                │         │ → must be DMY   │  │  │
│  │  │                             │         │ → Feb 1 ↑weight │  │  │
│  │  │ Cross-field sanity          │  0.20   │ due_date is     │  │  │
│  │  │  (issue < due?)             │         │ 2026-02-15.     │  │  │
│  │  │                             │         │ Both interp.    │  │  │
│  │  │                             │         │ satisfy → tie   │  │  │
│  │  │ Currency → locale map       │  0.10   │ If total is "$" │  │  │
│  │  │                             │         │ → US likely     │  │  │
│  │  └─────────────────────────────┴─────────┴─────────────────┘  │  │
│  │                                                               │  │
│  │  Aggregate → ranked interpretations with confidence            │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Output:                                                           │
│  {                                                                 │
│    value: "2026-01-02",           # top interpretation             │
│    confidence: 0.72,              # reflects ambiguity             │
│    alternatives: [                                                 │
│      {value: "2026-02-01", confidence: 0.28}                       │
│    ],                                                              │
│    warnings: ["ambiguous_date_format: MDY assumed based on locale  │
│                hint, but no unambiguous dates found in document    │
│                to confirm"]                                        │
│  }                                                                 │
│                                                                    │
│  Confidence 0.72 < typical threshold 0.80                          │
│  → field flagged for review                                         │
└──────────────────────────────────────────────────────────────────┘
```

**Key design:** Normalizers return **all interpretations ranked by confidence**, not just the top one. The UI can show "we picked Jan 2, but Feb 1 is also possible — click to switch." The alternative is stored, so switching is instant (no re-extraction).

### D.5.3 Money Normalizer

```
┌──────────────────────────────────────────────────────────────────┐
│              Money Normalization                                   │
│                                                                    │
│  Input: "€1.250,00"                                                │
│                                                                    │
│  Step 1: Currency detection                                        │
│    Symbol: "€" → EUR (confidence 0.99)                             │
│    Fallback chain: symbol > ISO code in text > schema default      │
│                    > document locale inference                     │
│                                                                    │
│  Step 2: Decimal separator inference                               │
│    "1.250,00" has both . and ,                                      │
│    → EUR + "1.250,00" pattern → European (. thousands, , decimal)  │
│    → value = 1250.00                                               │
│                                                                    │
│    Ambiguous cases:                                                │
│    "1,250" — is this 1250 (US) or 1.25 (EU)?                       │
│    Heuristic: if digit_count after separator == 3 and no other     │
│    separator → likely thousands → 1250.                            │
│    If == 2 → likely decimal → 1.25.                                │
│    Confidence reduced for ambiguous cases.                          │
│                                                                    │
│  Step 3: Sign and magnitude sanity                                 │
│    Negative amounts flagged (valid for credit notes, suspicious    │
│    for invoice totals).                                            │
│    Magnitude check: if total_amount > 1e9 or < 0.01, warning.      │
│                                                                    │
│  Output: {value: 1250.00, currency: "EUR", confidence: 0.95,       │
│           minor_units: 125000}  # integer cents for precision-     │
│                                  # safe DB storage and arithmetic  │
└──────────────────────────────────────────────────────────────────┘
```

### D.5.4 Registry Lookup Normalizer (Entity Linking)

```
┌──────────────────────────────────────────────────────────────────┐
│              Registry Lookup (Tenant Data Integration)             │
│                                                                    │
│  Use case: Tenant has a table of approved vendors. Extracted       │
│  "ACME Corp" should link to vendor record vendor_7f3a.             │
│                                                                    │
│  Tenant registers a registry (one-time setup):                     │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  POST /v1/registries                                         │  │
│  │  {                                                           │  │
│  │    "name": "vendors",                                        │  │
│  │    "lookup_field": "name",                                   │  │
│  │    "return_fields": ["vendor_id", "normalized_name"],        │  │
│  │    "match_strategy": "fuzzy",  # exact | fuzzy | phonetic   │  │
│  │    "data": [                                                 │  │
│  │      {"vendor_id": "v_7f3a", "name": "ACME Corporation"},    │  │
│  │      {"vendor_id": "v_8b2c", "name": "Globex Inc"},          │  │
│  │      ...                                                      │  │
│  │    ]                                                         │  │
│  │  }                                                           │  │
│  │                                                              │  │
│  │  Platform indexes this into a per-tenant search structure:   │  │
│  │  - exact: hash map (O(1) lookup)                             │  │
│  │  - fuzzy: trigram index + Levenshtein (bounded by max_dist)  │  │
│  │  - phonetic: Soundex/Metaphone index                         │  │
│  │                                                              │  │
│  │  Storage: PostgreSQL (source) + Redis (hot, indexed form)    │  │
│  │  Size limit: 100K entries per registry (Enterprise: 1M)      │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  At extraction time:                                               │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  normalize("ACME Corp", registry_lookup="vendors")           │  │
│  │                                                              │  │
│  │  1. Lookup "ACME Corp" in tenant's vendor registry (Redis)   │  │
│  │  2. Fuzzy match: "ACME Corp" ≈ "ACME Corporation"            │  │
│  │     Levenshtein distance: 8 (within threshold for len 16)    │  │
│  │  3. Return: {                                                 │  │
│  │       value: "ACME Corporation",  # canonical from registry  │  │
│  │       registry_match: {                                       │  │
│  │         vendor_id: "v_7f3a",                                 │  │
│  │         match_score: 0.87                                    │  │
│  │       },                                                     │  │
│  │       confidence: 0.87                                       │  │
│  │     }                                                        │  │
│  │                                                              │  │
│  │  No match → value = raw text, registry_match = null,          │  │
│  │             confidence unchanged from upstream                │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.6 Business Rule Validation Engine

Business rules are tenant-defined cross-field assertions that run **after** all fields are extracted and normalized. They catch semantic errors that no per-field check can: "line items don't sum to total" is only detectable once both `line_items` and `total_amount` are known.

### D.6.1 Rule Expression Language

```
┌──────────────────────────────────────────────────────────────────┐
│              Validation Rule DSL (Subset of CEL)                   │
│                                                                    │
│  Base: Google CEL (Common Expression Language)                     │
│        — Turing-incomplete, side-effect-free, bounded evaluation  │
│                                                                    │
│  Extensions for extraction domain:                                 │
│                                                                    │
│  Aggregations over array fields:                                   │
│    line_items[*].amount.sum()                                      │
│    line_items[*].quantity.max()                                    │
│    line_items.count()                                              │
│                                                                    │
│  Confidence access:                                                │
│    total_amount.confidence >= 0.90                                 │
│    vendor.name.confidence                                          │
│                                                                    │
│  Type-safe comparisons:                                            │
│    issue_date <= due_date        # both must be normalized dates   │
│    abs(a - b) < 0.01             # float tolerance                 │
│                                                                    │
│  Regex (RE2 only, no backtracking):                                │
│    invoice_number.matches("^INV-\\d{4}-\\d{6}$")                  │
│                                                                    │
│  Registry membership:                                              │
│    vendor.registry_match != null                                   │
│    vendor.name IN registry("approved_vendors")                     │
│                                                                    │
│  Disallowed (stripped from CEL):                                   │
│  • String concatenation (prevents building injection payloads)     │
│  • Macros beyond the standard list                                 │
│  • Any I/O or external function calls                              │
│  • Comprehensions with unbounded iteration (list size capped)      │
└──────────────────────────────────────────────────────────────────┘
```

### D.6.2 Rule Evaluation Semantics

```
┌──────────────────────────────────────────────────────────────────┐
│              Rule Outcomes and Confidence Impact                   │
│                                                                    │
│  Each rule has a severity: info | warning | error                  │
│                                                                    │
│  ┌─────────────┬──────────────────────┬─────────────────────────┐ │
│  │ Severity    │ On PASS              │ On FAIL                 │ │
│  ├─────────────┼──────────────────────┼─────────────────────────┤ │
│  │ info        │ Logged. No conf.     │ Logged. No conf. change.│ │
│  │             │ change.              │ Visible in API result.  │ │
│  ├─────────────┼──────────────────────┼─────────────────────────┤ │
│  │ warning     │ No change.           │ Overall confidence ×0.9 │ │
│  │             │                      │ Added to warnings[].    │ │
│  │             │                      │ If conf drops below     │ │
│  │             │                      │ review_threshold →      │ │
│  │             │                      │ route to review queue.  │ │
│  ├─────────────┼──────────────────────┼─────────────────────────┤ │
│  │ error       │ No change.           │ Extraction status =      │ │
│  │             │                      │ VALIDATION_FAILED.       │ │
│  │             │                      │ Result still stored      │ │
│  │             │                      │ (tenant can inspect)     │ │
│  │             │                      │ but webhook status is    │ │
│  │             │                      │ "failed".                │ │
│  └─────────────┴──────────────────────┴─────────────────────────┘ │
│                                                                    │
│  Rule evaluation error (e.g., null field referenced):              │
│    → rule result = SKIPPED (neither pass nor fail)                 │
│    → logged with reason                                            │
│    → does NOT affect confidence (we don't punish for missing data; │
│      the missing field itself already has low confidence)          │
│                                                                    │
│  Rule evaluation timeout (>50ms per rule, >500ms total):           │
│    → rule result = TIMEOUT                                         │
│    → schema flagged for complexity review                          │
│    → tenant alerted via webhook                                    │
└──────────────────────────────────────────────────────────────────┘
```

### D.6.3 Rule Evaluation Sandbox

```
┌──────────────────────────────────────────────────────────────────┐
│              Validation Rule Sandbox                               │
│                                                                    │
│  CEL runtime is in-process (not a separate sandbox like Gate 3     │
│  in Appendix C). This is safe BECAUSE:                             │
│                                                                    │
│  1. CEL is not Turing-complete (no unbounded loops/recursion)      │
│  2. CEL evaluation cost is bounded: O(expression_size × input_size)│
│  3. We cap both:                                                   │
│     - expression_size: compiled AST node count ≤ 1000              │
│     - input_size: extraction result ≤ 1MB                          │
│  4. No I/O, no FFI, no syscalls from CEL                           │
│  5. Timeout enforced by the host (Go context deadline / Python     │
│     signal.alarm equivalent)                                       │
│                                                                    │
│  This is the same trust model as PostgreSQL CHECK constraints or   │
│  JSON Schema validation — constrained enough to run in-process.    │
│                                                                    │
│  If we later allow more expressive rules (e.g., tenant-uploaded    │
│  Python UDFs), those would require the full gVisor sandbox          │
│  treatment from Appendix C, Gate 3.                                │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.7 Transactional Multi-Store Persistence

The extraction result must land atomically in four places. This is the classic "distributed transaction" problem solved with the transactional outbox pattern (same pattern as Appendix A.3 for webhooks, applied to extraction outputs).

### D.7.1 The Atomicity Problem

```
┌──────────────────────────────────────────────────────────────────┐
│              Naive Multi-Store Write (BROKEN)                      │
│                                                                    │
│   Worker:                                                          │
│     1. INSERT into PostgreSQL     ← commits                        │
│     2. PUT to S3                  ← succeeds                       │
│     3. *** WORKER CRASHES ***                                      │
│     4. Index in Elasticsearch     ← NEVER RUNS                     │
│     5. Publish to Kafka           ← NEVER RUNS                     │
│                                                                    │
│   Result: Document is "COMPLETED" in DB but:                       │
│   - Not searchable (ES missing)                                    │
│   - Customer never notified (no webhook)                           │
│   - No automatic recovery (DB already committed, message acked)    │
│                                                                    │
│   This is a PERMANENT INCONSISTENCY unless manually repaired.      │
└──────────────────────────────────────────────────────────────────┘
```

### D.7.2 Transactional Outbox Solution

```
┌──────────────────────────────────────────────────────────────────────────┐
│              Extraction Persistence: Outbox + Async Fan-Out               │
│                                                                           │
│   ┌──────────────────────────────────────────────────────────────────┐   │
│   │  Extraction Worker (synchronous, in Temporal activity)            │   │
│   │                                                                    │   │
│   │  SINGLE PostgreSQL transaction:                                    │   │
│   │  ┌────────────────────────────────────────────────────────────┐  │   │
│   │  │  BEGIN;                                                     │  │   │
│   │  │                                                             │  │   │
│   │  │  -- 1. The extraction record (metadata)                     │  │   │
│   │  │  INSERT INTO extractions (                                  │  │   │
│   │  │    extraction_id, document_id, tenant_id, schema_id,        │  │   │
│   │  │    version, status, overall_confidence, created_at          │  │   │
│   │  │  ) VALUES (...) ON CONFLICT (document_id, version)          │  │   │
│   │  │    DO UPDATE SET ... ;  -- idempotency                      │  │   │
│   │  │                                                             │  │   │
│   │  │  -- 2. Structured fields (one row per field, queryable)     │  │   │
│   │  │  INSERT INTO extracted_fields (                             │  │   │
│   │  │    extraction_id, field_path, field_type,                   │  │   │
│   │  │    value_text, value_number, value_date, value_json,        │  │   │
│   │  │    confidence, source_page, source_bbox                     │  │   │
│   │  │  ) VALUES (...), (...), ... ON CONFLICT DO UPDATE ...;      │  │   │
│   │  │                                                             │  │   │
│   │  │  -- 3. Document status flip                                 │  │   │
│   │  │  UPDATE documents SET status = 'COMPLETED',                 │  │   │
│   │  │    completed_at = now() WHERE id = :doc_id;                 │  │   │
│   │  │                                                             │  │   │
│   │  │  -- 4. Outbox entry (drives async fan-out)                  │  │   │
│   │  │  INSERT INTO extraction_outbox (                            │  │   │
│   │  │    outbox_id, extraction_id, payload_json,                  │  │   │
│   │  │    targets, status                                          │  │   │
│   │  │  ) VALUES (                                                  │  │   │
│   │  │    gen_ulid(), :eid, :full_result_json,                      │  │   │
│   │  │    '["s3","elasticsearch","kafka"]', 'pending'              │  │   │
│   │  │  );                                                          │  │   │
│   │  │                                                             │  │   │
│   │  │  COMMIT;   ◄── All or nothing. Crash before → nothing.       │  │   │
│   │  │                Crash after → outbox guarantees fan-out.      │  │   │
│   │  └────────────────────────────────────────────────────────────┘  │   │
│   │                                                                    │   │
│   │  Return to Temporal: extraction_id                                 │   │
│   └──────────────────────────────────────────────────────────────────┘   │
│                                     │                                    │
│                                     │  Outbox row visible to relay       │
│                                     ▼  (LISTEN/NOTIFY or poll)           │
│   ┌──────────────────────────────────────────────────────────────────┐   │
│   │  Outbox Relay Worker (separate pod pool, continuous loop)          │   │
│   │                                                                    │   │
│   │  SELECT * FROM extraction_outbox                                   │   │
│   │    WHERE status = 'pending' ORDER BY outbox_id LIMIT 100           │   │
│   │    FOR UPDATE SKIP LOCKED;  -- multiple relays, no double-process  │   │
│   │                                                                    │   │
│   │  For each row:                                                     │   │
│   │    ┌─────────────────────────────────────────────────────────┐    │   │
│   │    │  Target: s3                                              │    │   │
│   │    │    PUT s3://results/{tenant}/{doc_id}/v{version}.json     │    │   │
│   │    │    (idempotent — same key → overwrite)                    │    │   │
│   │    │  ✓ mark target complete in outbox row                    │    │   │
│   │    ├─────────────────────────────────────────────────────────┤    │   │
│   │    │  Target: elasticsearch                                   │    │   │
│   │    │    PUT /extractions/_doc/{extraction_id}                  │    │   │
│   │    │    (idempotent — PUT with fixed ID → upsert)              │    │   │
│   │    │  ✓ mark target complete                                  │    │   │
│   │    ├─────────────────────────────────────────────────────────┤    │   │
│   │    │  Target: kafka                                           │    │   │
│   │    │    Produce to topic: extraction.completed                 │    │   │
│   │    │    Key: document_id (ordering)                            │    │   │
│   │    │    Headers: idempotency-key = extraction_id               │    │   │
│   │    │    (Kafka idempotent producer enabled)                    │    │   │
│   │    │  ✓ mark target complete                                  │    │   │
│   │    └─────────────────────────────────────────────────────────┘    │   │
│   │                                                                    │   │
│   │  UPDATE extraction_outbox SET status = 'done'                      │   │
│   │    WHERE outbox_id = :id AND targets_complete = targets;           │   │
│   │                                                                    │   │
│   │  On failure of any target: retry with backoff. Row stays           │   │
│   │  'pending' until ALL targets succeed. Partial progress tracked     │   │
│   │  per-target (targets_complete bitmap).                             │   │
│   └──────────────────────────────────────────────────────────────────┘   │
│                                                                           │
│   CRASH SCENARIOS:                                                        │
│   • Worker crashes mid-transaction → ROLLBACK. Nothing persisted.         │
│     Temporal retries activity → re-run extraction (idempotent).           │
│   • Worker crashes after COMMIT but before Temporal ack → Temporal        │
│     retries → ON CONFLICT DO UPDATE → no duplicate rows. Outbox relay     │
│     has already started (or will start) processing the row.               │
│   • Relay crashes after S3 PUT but before ES index → row stays 'pending', │
│     targets_complete shows S3 done. Next relay pass skips S3, does ES.    │
│   • All relays down → outbox accumulates. No data loss. Catches up        │
│     when relays recover. Alert fires on outbox depth > 10K.               │
└──────────────────────────────────────────────────────────────────────────┘
```

### D.7.3 Data Model

```sql
-- The extraction record (one per document per schema version)
CREATE TABLE extractions (
    extraction_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id      UUID NOT NULL REFERENCES documents(id),
    tenant_id        UUID NOT NULL,
    schema_id        UUID NOT NULL REFERENCES extraction_schemas(schema_id),
    version          INTEGER NOT NULL DEFAULT 1,  -- incr on re-extraction

    status           VARCHAR(24) NOT NULL,  -- completed / review_required /
                                            -- validation_failed
    overall_confidence NUMERIC(4,3),        -- 0.000 - 1.000

    full_result_s3_key VARCHAR(512),        -- where the full JSON blob lives
    ml_artifacts_s3_prefix VARCHAR(512),    -- pointer to source ML outputs
                                            -- (for lazy re-extraction)

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,

    -- Idempotency: (document, version) is unique
    UNIQUE (document_id, version)
);
CREATE INDEX idx_extractions_tenant_doc ON extractions (tenant_id, document_id);
CREATE INDEX idx_extractions_review ON extractions (tenant_id, status)
    WHERE status = 'review_required';

-- Individual fields (EAV-style for flexible querying)
-- Partitioned by tenant_id hash for scale
CREATE TABLE extracted_fields (
    extraction_id    UUID NOT NULL REFERENCES extractions(extraction_id),
    field_path       VARCHAR(256) NOT NULL,   -- "vendor.name", "line_items[0].amount"
    field_type       VARCHAR(16) NOT NULL,    -- string / number / date / money / ...

    -- Typed columns — exactly one is non-null per row, matching field_type
    value_text       TEXT,
    value_number     NUMERIC(20,6),
    value_date       DATE,
    value_timestamp  TIMESTAMPTZ,
    value_bool       BOOLEAN,
    value_json       JSONB,                   -- for nested objects / arrays

    -- For money specifically: store as integer minor units to avoid float issues
    value_money_minor BIGINT,                 -- cents / pence / etc.
    value_money_currency CHAR(3),             -- ISO 4217

    confidence       NUMERIC(4,3),
    source_page      INTEGER,
    source_bbox      NUMERIC(6,4)[4],         -- [x0,y0,x1,y1] normalized
    normalization_warnings TEXT[],

    PRIMARY KEY (extraction_id, field_path)
);
-- Most common query: "find documents where vendor.name = X"
CREATE INDEX idx_fields_tenant_path_text
    ON extracted_fields (field_path, value_text)
    INCLUDE (extraction_id);
CREATE INDEX idx_fields_tenant_path_date
    ON extracted_fields (field_path, value_date)
    WHERE value_date IS NOT NULL;
CREATE INDEX idx_fields_tenant_path_money
    ON extracted_fields (field_path, value_money_minor)
    WHERE value_money_minor IS NOT NULL;

-- Outbox for async fan-out
CREATE TABLE extraction_outbox (
    outbox_id        CHAR(26) PRIMARY KEY,    -- ULID (time-sortable)
    extraction_id    UUID NOT NULL,
    payload_json     JSONB NOT NULL,          -- full result (for ES + Kafka)
    targets          VARCHAR(16)[] NOT NULL,  -- ['s3','elasticsearch','kafka']
    targets_complete VARCHAR(16)[] NOT NULL DEFAULT '{}',
    status           VARCHAR(12) NOT NULL DEFAULT 'pending',
    attempts         INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,

    CONSTRAINT valid_status CHECK (status IN ('pending','done','failed'))
);
CREATE INDEX idx_outbox_pending ON extraction_outbox (outbox_id)
    WHERE status = 'pending';
-- Partitioned by created_at (daily). Old 'done' partitions dropped after 7 days.
```

**Why EAV (entity-attribute-value) for `extracted_fields`:** Tenants define arbitrary schemas with arbitrary field names. We cannot have a column per field (schema migrations on every tenant schema change). We cannot use a single JSONB column for everything (no efficient range queries on dates/numbers). EAV with typed columns + targeted indexes gives both flexibility and query performance.

### D.7.4 Elasticsearch Index Structure

```
┌──────────────────────────────────────────────────────────────────┐
│              Search Index Design                                   │
│                                                                    │
│  Index: extractions-{tenant_id_hash_bucket}-{YYYYMM}               │
│         (tenant-bucketed for isolation, time-bucketed for rollover)│
│                                                                    │
│  Document structure:                                               │
│  {                                                                 │
│    "_id": "{extraction_id}",                                       │
│    "tenant_id": "...",            ← filter term on EVERY query     │
│    "document_id": "...",                                           │
│    "schema_name": "invoice",                                       │
│    "status": "completed",                                          │
│    "confidence": 0.88,                                             │
│    "created_at": "2026-02-26T...",                                 │
│                                                                    │
│    "full_text": "...",            ← concatenated OCR text,          │
│                                     analyzed (stemming, stopwords) │
│                                                                    │
│    "fields": {                    ← dynamic object, field names     │
│      "invoice_number": "2024-0892",     unknown at index time       │
│      "vendor_name": "ACME Corp",                                   │
│      "issue_date": "2026-01-14",                                   │
│      "total_amount": 4250.00,                                      │
│      "total_currency": "USD"                                       │
│    },                                                              │
│                                                                    │
│    "fields_text": {               ← same values, keyword type       │
│      ...                              (exact match, aggregations)   │
│    }                                                               │
│  }                                                                 │
│                                                                    │
│  Mapping:                                                          │
│    fields.*       → dynamic: true, analyzed text + keyword multi   │
│    fields_text.*  → dynamic: true, keyword only                    │
│    full_text      → text, english analyzer                         │
│    tenant_id      → keyword (and mandatory filter — see below)     │
│                                                                    │
│  TENANT ISOLATION AT QUERY TIME:                                   │
│  API layer wraps EVERY query in:                                   │
│    {"bool": {"filter": [{"term": {"tenant_id": <caller>}}],        │
│              "must": [<user_query>]}}                              │
│  Tenant cannot remove this filter (it's added server-side,         │
│  after parsing the tenant's search request).                        │
│                                                                    │
│  Index Lifecycle Management (ILM):                                 │
│    Hot (writes):   0-7 days    → nvme SSD                          │
│    Warm (reads):   7-90 days   → gp3 SSD, read replicas only        │
│    Cold (rare):    90-365 days → compressed, searchable snapshots   │
│    Delete:         > tenant retention policy                        │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.8 Human-in-the-Loop Review Workflow

Low-confidence extractions are routed to a human review queue. This is both a quality control mechanism and a training data source for future model improvements.

### D.8.1 Review Trigger and Queue

```
┌──────────────────────────────────────────────────────────────────┐
│              Review Queue Architecture                             │
│                                                                    │
│  Trigger: extraction.overall_confidence < schema.review_threshold  │
│           OR any required field has confidence < field threshold   │
│           OR any validation rule with severity=warning failed      │
│           OR tenant has "review all" mode enabled (e.g., first     │
│              100 docs while tuning a new schema)                   │
│                                                                    │
│  On trigger (inside the same DB transaction as extraction):        │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  INSERT INTO review_tasks (                                  │  │
│  │    task_id, extraction_id, tenant_id, priority,              │  │
│  │    frozen_result, fields_needing_review,                     │  │
│  │    page_images_s3, status                                    │  │
│  │  ) VALUES (...);                                             │  │
│  │                                                              │  │
│  │  frozen_result = complete extraction snapshot at review time │  │
│  │  (if schema changes while task is in queue, reviewer still   │  │
│  │   sees the original field set)                               │  │
│  │                                                              │  │
│  │  priority = f(confidence, tenant_tier, document_age)         │  │
│  │    — lower confidence → higher priority                      │  │
│  │    — enterprise tier → higher priority                       │  │
│  │    — older docs → higher priority (FIFO-ish)                 │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Webhook sent: document.review_required                            │
│  (Tenant's reviewers get notified immediately, can act via UI)     │
└──────────────────────────────────────────────────────────────────┘
```

### D.8.2 Review UI Data Contract

```
┌──────────────────────────────────────────────────────────────────┐
│              Reviewer UI (Side-by-Side Layout)                     │
│                                                                    │
│  ┌──────────────────────────┬──────────────────────────────────┐  │
│  │  LEFT: Document Image     │  RIGHT: Extracted Fields          │  │
│  │                           │                                   │  │
│  │  ┌─────────────────────┐  │  ┌─────────────────────────────┐ │  │
│  │  │  Page 1 rendered    │  │  │  Invoice Number              │ │  │
│  │  │                      │  │  │  ┌──────────────────┐ 0.94  │ │  │
│  │  │  [ACME Corp] ◄──────────────┤  │ 2024-0892        │      │ │  │
│  │  │  Invoice #2024-0892 │  │  │  └──────────────────┘      │ │  │
│  │  │                      │  │  │  ◄── bbox highlight on     │ │  │
│  │  │  ┌────────────────┐ │  │  │      hover in left pane    │ │  │
│  │  │  │  Table...       │ │  │  │                             │ │  │
│  │  │  └────────────────┘ │  │  │  Vendor Name          0.72  │ │  │
│  │  │                      │  │  │  ┌──────────────────┐ ⚠    │ │  │
│  │  │  Total: [$4,250.00] │  │  │  │ ACME Corp        │      │ │  │
│  │  │          ◄──────────────────┤  └──────────────────┘      │ │  │
│  │  │                      │  │  │  Alternatives:              │ │  │
│  │  └─────────────────────┘  │  │  ○ ACME Corporation (reg.)  │ │  │
│  │                           │  │  ○ Other: __________         │ │  │
│  │  Page nav: [1] 2 3 ...    │  │                             │ │  │
│  │                           │  │  Issue Date           0.68  │ │  │
│  │                           │  │  ┌──────────────────┐ ⚠    │ │  │
│  │                           │  │  │ 2026-01-02       │      │ │  │
│  │                           │  │  └──────────────────┘      │ │  │
│  │                           │  │  Alternatives:              │ │  │
│  │                           │  │  ○ 2026-02-01 (EU interp.)  │ │  │
│  │                           │  │                             │ │  │
│  │                           │  │  [Approve All] [Reject Doc] │ │  │
│  │                           │  └─────────────────────────────┘ │  │
│  └──────────────────────────┴──────────────────────────────────┘  │
│                                                                    │
│  Interaction contract:                                             │
│  • Click field → highlight source bbox on image (from source_bbox) │
│  • Click bbox on image → scroll to corresponding field              │
│  • Edit field → confidence becomes 1.0 (human-verified)             │
│  • Select alternative → swap value, confidence = 1.0                │
│  • Approve All → accept machine extraction as-is, confidence        │
│    unchanged                                                        │
│  • Reject Doc → mark extraction as FAILED, optionally add reason    │
│                                                                    │
│  Review data served from PostgreSQL (not ES) for strong             │
│  consistency — reviewer must see the exact data they're editing.   │
└──────────────────────────────────────────────────────────────────┘
```

### D.8.3 Correction Capture and Feedback Loop

```
┌──────────────────────────────────────────────────────────────────┐
│              Correction Feedback Loop                              │
│                                                                    │
│  Reviewer submits corrections:                                     │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  POST /v1/review-tasks/{task_id}/submit                      │  │
│  │  {                                                           │  │
│  │    "corrections": {                                          │  │
│  │      "issue_date": "2026-02-01",  ← reviewer chose EU interp.│  │
│  │      "vendor.name": "ACME Corporation"  ← registry match     │  │
│  │    },                                                        │  │
│  │    "approved_as_is": ["invoice_number", "total_amount"],     │  │
│  │    "reject": false                                           │  │
│  │  }                                                           │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Server processing:                                                │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  1. Apply corrections to extraction (creates version 2):     │  │
│  │     - New extraction row (version=2, status=completed)       │  │
│  │     - New extracted_fields rows (corrected values, conf=1.0) │  │
│  │     - Copy unchanged fields from v1                          │  │
│  │     - v1 remains in DB (audit trail, never deleted)          │  │
│  │                                                              │  │
│  │  2. Re-run validation rules (v2 might now pass rules that    │  │
│  │     v1 failed)                                               │  │
│  │                                                              │  │
│  │  3. Re-persist via outbox → S3 v2 blob, ES reindex, Kafka    │  │
│  │     event: document.review_completed                         │  │
│  │                                                              │  │
│  │  4. Store correction as training signal:                     │  │
│  │     INSERT INTO extraction_corrections (                     │  │
│  │       task_id, field_path,                                    │  │
│  │       machine_value, machine_confidence,                      │  │
│  │       human_value,                                            │  │
│  │       correction_type  -- 'edit' | 'alternative' | 'approve' │  │
│  │     );                                                        │  │
│  │                                                              │  │
│  │  5. Close review task (status='completed')                   │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Correction data uses:                                             │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  • Per-tenant analytics: "your issue_date field is wrong     │  │
│  │    30% of the time — consider adding a locale_hint to         │  │
│  │    your schema"                                               │  │
│  │                                                              │  │
│  │  • Schema binding improvement suggestions: if reviewers       │  │
│  │    consistently pick a different entity than the binding      │  │
│  │    selected, suggest modifying the binding.                   │  │
│  │                                                              │  │
│  │  • ML model fine-tuning data: (image, bbox, corrected_label) │  │
│  │    tuples feed into NER model retraining (Appendix B.6).      │  │
│  │    Privacy: corrections are tenant-scoped by default.         │  │
│  │    Tenant opt-in to contribute to shared model improvement.   │  │
│  │                                                              │  │
│  │  • Normalizer calibration: if "01/02/2026" → EU interp is     │  │
│  │    consistently the correction for this tenant, auto-suggest │  │
│  │    updating locale_hint to "en-GB".                           │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.9 Lazy Re-Extraction (Schema Evolution Without Re-OCR)

When a tenant updates their extraction schema, existing documents' results become stale. Re-running the full pipeline (upload → validation → OCR → NER) on 500K historical documents would cost thousands of GPU-hours. Instead, we re-run **only extraction** from the cached ML outputs.

### D.9.1 Re-Extraction Trigger and Flow

```
┌──────────────────────────────────────────────────────────────────┐
│              Lazy Re-Extraction on Schema Change                   │
│                                                                    │
│  Tenant activates invoice_v4 (was v3):                              │
│                                                                    │
│  Option A: Lazy (default)                                           │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  - v3 results remain valid and queryable                     │  │
│  │  - When tenant requests GET /documents/{id}/extraction:      │  │
│  │      if latest extraction.schema_id != tenant's active:      │  │
│  │        → enqueue re-extraction (async)                       │  │
│  │        → return v3 result with header:                       │  │
│  │            X-Extraction-Stale: true                          │  │
│  │            X-Extraction-Refresh-Queued: true                 │  │
│  │      else:                                                    │  │
│  │        → return current                                       │  │
│  │  - Re-extraction runs, creates v{n+1}                         │  │
│  │  - Next request returns fresh result                          │  │
│  │                                                              │  │
│  │  Cost: only docs actually accessed get re-extracted.          │  │
│  │  Pareto: 80% of historical docs are never accessed again.     │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Option B: Eager (tenant-triggered bulk re-extraction)              │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  POST /v1/schemas/{schema_id}/backfill                       │  │
│  │  { "filter": {"created_after": "2026-01-01"},                │  │
│  │    "batch_size": 1000, "rate_limit": "100/min" }             │  │
│  │                                                              │  │
│  │  → Spawns background job that enqueues re-extraction for     │  │
│  │    all matching docs at the specified rate.                   │  │
│  │  → Progress queryable via GET /v1/backfills/{job_id}         │  │
│  │  → Tenant pays for this (it's their choice to eager-refresh) │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### D.9.2 Re-Extraction Worker Path

```
┌──────────────────────────────────────────────────────────────────┐
│              Re-Extraction: Skip the Expensive Parts               │
│                                                                    │
│  Input: document_id, target_schema_id                              │
│                                                                    │
│  1. Load existing extraction record → get ml_artifacts_s3_prefix   │
│     (This is why we store the pointer: ML outputs are immutable    │
│      and cached in S3 from the original run.)                      │
│                                                                    │
│  2. JUMP DIRECTLY to Stage E1 (page output collection)             │
│     using the SAME S3 paths as the original extraction.            │
│                                                                    │
│     Skipped:                                                       │
│       ✗ Upload (file is already in trusted bucket)                 │
│       ✗ Validation gates (already passed)                          │
│       ✗ OCR (outputs cached in S3)                                 │
│       ✗ Layout analysis (cached)                                   │
│       ✗ NER / Classification (cached)                              │
│                                                                    │
│     Re-run:                                                        │
│       ✓ E1-E6: Collection → Resolution → Mapping → Normalization   │
│               → Validation → Persistence                           │
│       All CPU-only, deterministic, fast (~5-30s for 100-page doc)  │
│                                                                    │
│  3. Persist as version {latest + 1}                                │
│                                                                    │
│  Cost comparison (100-page scanned PDF):                           │
│    Full pipeline:    ~$0.04/doc  (GPU OCR + NER dominates)         │
│    Re-extraction:    ~$0.0001/doc  (CPU only, ~5s)                 │
│    → 400× cheaper                                                  │
│                                                                    │
│  Retention dependency: ML artifacts S3 lifecycle must match        │
│  tenant's re-extraction window. If artifacts aged to Glacier,      │
│  re-extraction must restore from Glacier first (hours of latency,  │
│  but still cheaper than full GPU re-process).                      │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.10 Scaling & Capacity

### D.10.1 Per-Stage Scaling Characteristics

| Stage | Latency p50 (100pg doc) | CPU/Mem per Doc | Bottleneck | Scaling |
|---|---|---|---|---|
| E1 — Collection | 2s | 0.1 vCPU, 50MB | S3 throughput (not our limit) | Parallel S3 reads (50 concurrent). Pod does multiple docs concurrently. |
| E2 — Entity Resolution | 1s | 0.5 vCPU, 100MB | Clustering is O(N²) worst case; N = entities per doc (~1K for 100pg). Bounded with LSH pre-filter. | CPU-bound. Scales on queue depth. |
| E3 — Schema Mapping | 0.5s | 0.2 vCPU, 20MB | Binding evaluation. Bounded by complexity cap. | Trivial. Precompiled schemas. |
| E4 — Normalization | 0.3s | 0.1 vCPU, 10MB | None (pure functions) | Trivial. |
| E5 — Validation | 0.1s | 0.05 vCPU, 5MB | None (bounded CEL evaluation) | Trivial. |
| E6 — Persistence | 0.5s (sync DB) + async (outbox) | 0.1 vCPU, 50MB (result blob) | PostgreSQL write throughput on primary | Batched INSERTs. Outbox relay scales independently. |

```
┌──────────────────────────────────────────────────────────────────┐
│              Extraction Throughput Math                            │
│                                                                    │
│  Target: 170 docs/sec (matches ML output rate, Section 4.2)        │
│                                                                    │
│  Per extraction worker pod:                                        │
│    - Processes stages E1-E6 sequentially per document              │
│    - But handles multiple documents concurrently (async I/O)       │
│    - Concurrency: 10 documents in flight per pod                   │
│    - Per-doc latency: ~4.5s (sum of p50 above)                     │
│    - Per-pod throughput: 10 / 4.5 ≈ 2.2 docs/sec                   │
│                                                                    │
│  Required pods at peak: 170 / 2.2 ≈ 78 pods                        │
│  KEDA config: min 10, max 120, target 50 docs per pod in queue     │
│                                                                    │
│  Pod sizing: 2 vCPU, 4GB RAM (handles 10 concurrent × ~400MB       │
│              combined working set + overhead)                      │
│                                                                    │
│  Outbox relay pods (separate pool):                                │
│    - Each relay processes ~50 outbox rows/sec (3 target writes     │
│      per row, ~20ms each, 10 concurrent)                           │
│    - At 170 docs/sec: need ~4 relay pods (min 2, max 10)           │
└──────────────────────────────────────────────────────────────────┘
```

### D.10.2 Database Write Load

```
┌──────────────────────────────────────────────────────────────────┐
│              PostgreSQL Write Load From Extraction                 │
│                                                                    │
│  Per document (avg 20 extracted fields):                            │
│    - 1 INSERT into extractions                                      │
│    - 20 INSERT into extracted_fields (batched single statement)     │
│    - 1 UPDATE documents                                             │
│    - 1 INSERT into extraction_outbox                                │
│    = 4 statements, ~24 rows, 1 transaction                          │
│                                                                    │
│  At 170 docs/sec:                                                   │
│    = 680 statements/sec, ~4,080 rows/sec, 170 transactions/sec      │
│                                                                    │
│  PostgreSQL on r6g.4xlarge (16 vCPU, 128GB RAM):                    │
│    - Sustains ~5,000 write transactions/sec easily                  │
│    - Sustains ~50,000 row inserts/sec (batched)                     │
│    → Headroom: ~30× above current peak                              │
│                                                                    │
│  extracted_fields table growth:                                     │
│    170 docs/sec × 20 fields × 86,400 sec/day ≈ 294M rows/day peak   │
│    Realistic (not constant peak): ~50M rows/day                     │
│    At ~200 bytes/row: ~10GB/day                                     │
│                                                                    │
│  → Table partitioned by month. Old partitions moved to cheap        │
│    storage or dropped per tenant retention policy.                  │
│  → Citus sharding by tenant_id ready for when single-primary        │
│    writes are exceeded (Section 3.4.1 trigger: write p99 > 100ms). │
└──────────────────────────────────────────────────────────────────┘
```

---

## D.11 Failure Modes & Mitigations

| Failure | Impact | Mitigation |
|---|---|---|
| **Worker crash mid-extraction** | Document stuck in EXTRACTING state | Temporal retries the activity. Extraction is deterministic and idempotent (ON CONFLICT DO UPDATE). Full re-run produces identical result. |
| **PostgreSQL primary failover during COMMIT** | Transaction may have committed or not — unknown | After failover (< 60s per Section 6.3), Temporal retry checks: `SELECT ... WHERE document_id=? AND version=?`. If row exists → return existing extraction_id (idempotent success). If not → re-run. |
| **Tenant schema with pathological binding** (e.g., complexity slipped past static analysis) | Per-document extraction slow or hung | 100ms per-binding timeout, 5s per-schema timeout. Timeout → field=null, schema flagged. After 10 timeouts for same schema in 1h → schema auto-deprecated, tenant alerted. |
| **ML artifacts deleted from S3** (e.g., lifecycle policy misconfiguration) | Re-extraction impossible | ML artifact lifecycle tied to document retention (not shorter). Artifact existence checked at E1; if missing → extraction fails gracefully with clear error. Operator can re-run full pipeline from trusted bucket (document itself still exists). |
| **Outbox relay lags behind** (e.g., ES cluster degraded) | Results in PostgreSQL but not searchable, webhook delayed | Outbox depth metric monitored. Alert at > 10K pending rows. Relays retry with backoff per target. ES/Kafka circuit breakers prevent thrashing. Results are durable (in PostgreSQL) — fan-out catches up when targets recover. |
| **Registry lookup Redis miss** (Redis evicted or cold) | Normalization slower (fallback to PostgreSQL) | Registry indices have TTL > typical access interval. Lazy rehydration on miss. Normalization latency budget includes fallback path (budget: 50ms per registry lookup). |
| **Tenant deletes schema while docs are queued** | Queued docs reference deleted schema | Schemas are never hard-deleted, only deprecated. Deprecated schemas can still be used for extraction of already-queued docs. Deprecation prevents selection for NEW documents only. |
| **Corrupt ML output JSON** (rare — ML worker wrote bad data) | E1 parse fails | Per-page parse errors are logged and that page's entities are skipped. If > 5% of pages unparseable → extraction fails, document flagged for ML re-run. This is a pipeline bug signal, not a tenant error. |

---

## D.12 Cost Estimate (Extraction Subsystem)

| Component | Sizing | Monthly Cost (us-east-1) |
|---|---|---|
| Extraction workers | 78 × m6i.large pods (2 vCPU, 8GB), 80% spot | ~$1,350 |
| Outbox relay workers | 4 × t3.medium pods | ~$120 |
| PostgreSQL storage (extracted_fields) | ~300GB/month growth, partitioned, gp3 | ~$35 |
| S3 result blobs | ~50GB/month (JSON is small, ~10KB/doc) | ~$2 |
| Elasticsearch cluster | 3 × r6g.xlarge data nodes + 3 master nodes | ~$1,800 |
| Redis (schema cache, registries) | Shared with existing cluster (Section 3.4) — marginal | ~$50 |
| **Total** | | **~$3,360/month** |

Per-document extraction cost: ~$0.000025 (0.0025 cents). This is ~300× cheaper than the ML stage (Appendix B: ~$0.008/doc) because there is no GPU.

---

## D.13 Key Design Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| **Deterministic extraction** (no ML in this stage) | Reproducibility, cheap re-extraction, auditable logic | Complex disambiguation (e.g., "which MONEY is the total") must be encoded as heuristics or pushed to ML stage |
| **Custom binding DSL** (not JSONPath/Lua) | Exactly the expressiveness needed, statically analyzable, safe | Tenants must learn our DSL. Mitigated with schema authoring UI + good docs. |
| **EAV schema for extracted_fields** | Tenant-defined field names without DDL migrations | Less storage-efficient than dedicated columns. Queries need field_path filter (always indexed). |
| **Transactional outbox for multi-store writes** | Guaranteed eventual consistency without distributed transactions | Slight latency for ES index + webhook (async, typically < 1s behind DB commit). Acceptable for our SLOs. |
| **Immutable schema versions** | Reproducible extraction, auditable history | Can't "hotfix" a schema — must create new version and optionally backfill. This is a feature, not a bug (audit trail). |
| **Lazy re-extraction** (default) vs eager | Most historical docs are never re-accessed; don't pay to re-extract them | Stale results briefly returned after schema change (clearly flagged with header). Tenant can force eager backfill if needed. |
| **Human review for low confidence** (not silent return) | Tenants prefer knowing when to distrust rather than silently receiving bad data | Latency for reviewed docs includes human time. Review is optional — tenant can set review_threshold to 0 to disable. |
| **Normalizer returns alternatives** | Reviewer can one-click swap; no re-extraction needed | Slightly larger result payloads (include alternative interpretations) |

---

## D.14 Summary

The extraction subsystem is a deterministic, CPU-only pipeline that transforms raw ML outputs into tenant-defined structured data through six sequential stages:

| Stage | Function | Key Mechanism |
|---|---|---|
| **E1 — Collection** | Gather all per-page ML outputs | Streaming parallel S3 reads, merge-sort by page, bounded memory |
| **E2 — Entity Resolution** | Merge cross-page mentions into canonical entities | Graph clustering with string/spatial similarity edges, table reconstruction across page breaks |
| **E3 — Schema Mapping** | Assign entities to tenant-defined fields | Compiled binding DSL with spatial predicates (SELECT/WHERE/ORDER/LIMIT over entity set) |
| **E4 — Normalization** | Canonicalize values (dates → ISO, money → typed) | Pluggable normalizers returning ranked interpretations + registry lookup for entity linking |
| **E5 — Validation** | Cross-field business logic | Restricted CEL expressions with confidence-impact severity levels |
| **E6 — Persistence** | Atomic multi-store write | PostgreSQL transaction + transactional outbox → async fan-out to S3, Elasticsearch, Kafka |

**Key properties:**
- **Deterministic**: same ML inputs + same schema → identical output, always. Enables 400× cheaper re-extraction on schema change (CPU-only re-run from cached ML artifacts).
- **Tenant-safe**: DSL is non-Turing-complete with static complexity bounds, compile-time analysis, and per-binding/per-schema timeouts. CEL for validation rules. No arbitrary tenant code execution.
- **Atomic**: single PostgreSQL transaction guarantees all-or-nothing for structured data + outbox entry. Outbox relay guarantees eventual delivery to non-transactional stores (idempotent writes).
- **Versioned**: schema versions and extraction versions are immutable once used. Full audit trail. Reviewer corrections create new extraction versions, never mutate history.
- **Feedback-aware**: low-confidence extractions route to human review. Corrections captured as training signals for ML fine-tuning, schema improvement suggestions, and normalizer calibration.

**Scale**: ~78 extraction pods + ~4 outbox relay pods handle 170 docs/sec peak at ~$3.4K/month — 3× cheaper than the ML subsystem because there is no GPU dependency.

---

# Appendix E: Failure & Error Logging Subsystem

This appendix is a standalone deep-dive into the platform's failure logging architecture. Section 7 (Observability) defines the stack (Prometheus, ELK/Loki, Jaeger). Section 13.2 defines the security audit trail. This appendix specifies **what** gets logged when something fails, **how** it flows from the point of failure to operators and tenants, and the infrastructure that makes failure logging itself reliable. Every failure mode documented in Sections 6.3, A.12, B.10, C.10, and D.11 must produce a structured, queryable, alertable log event — this appendix defines that contract.

---

## E.1 Problem Statement & Design Principles

### E.1.1 Why Failure Logging Needs Its Own Architecture

In a distributed async pipeline (upload → validation → ML → extraction → webhook), a single document failure can produce events across 5+ services, 3+ queues, 2+ databases, and multiple Kubernetes nodes. Without deliberate design:

- **Failures are invisible**: A message silently lands in a DLQ, no one notices for days.
- **Failures are scattered**: Error information is spread across pod stdout, application database status column, SQS DLQ, Temporal workflow history, S3 forensics bucket. Correlating requires manual investigation across 4 systems.
- **Failures are ambiguous**: A log line says "error processing document" — was this a corrupt file? An OOM? A bug? A transient network issue? Who is affected?
- **Failures are lossy**: The pod that knew why it failed has been replaced by Kubernetes. Its logs were in ephemeral local storage. Gone.

### E.1.2 Design Principles

```
┌──────────────────────────────────────────────────────────────────┐
│              Failure Logging Design Principles                     │
│                                                                    │
│  1. EVERY FAILURE PRODUCES A STRUCTURED EVENT                      │
│     Not a text log line — a typed, schema-validated JSON event     │
│     with machine-parseable fields. "error processing doc" is       │
│     never acceptable. Every event has: who, what, where, when,     │
│     why (root cause category), and impact (blast radius).          │
│                                                                    │
│  2. FAILURE EVENTS ARE DURABLE                                     │
│     Failure logs must survive the failure they describe.            │
│     Pod crashes → logs must already have been shipped.              │
│     Network partition → buffer locally, forward when healed.       │
│     Logging pipeline down → dead-letter to disk, alert on lag.     │
│                                                                    │
│  3. FAILURES ARE CORRELATED BY TRACE                               │
│     Every document processing request carries a trace_id (W3C      │
│     Trace Context) from upload initiation through webhook delivery. │
│     All failure events include this trace_id, enabling one-click   │
│     "show me everything that went wrong for this document."        │
│                                                                    │
│  4. FAILURES HAVE AN AUDIENCE                                      │
│     Some failures are for operators (infra, capacity).             │
│     Some are for tenants (their file is corrupt, their webhook     │
│     is down). Some are for security (malware, intrusion attempt).  │
│     The logging system routes to the right audience.               │
│                                                                    │
│  5. FAILURE LOGGING ITSELF MUST NOT CAUSE FAILURES                 │
│     Logging is fire-and-forget from the application's perspective. │
│     Logging pipeline backpressure must never block document         │
│     processing. Logging failures are reported via a separate       │
│     channel (infrastructure metrics, not the logging pipeline).    │
│                                                                    │
│  6. SENSITIVE DATA IS REDACTED, NOT OMITTED                        │
│     Failure logs must be rich enough for debugging but must not     │
│     contain: file contents, PII, credentials, full request bodies. │
│     Redaction happens at the source (structured logging library),   │
│     not downstream (filter after the fact is unreliable).          │
│                                                                    │
│  7. RETENTION MATCHES COMPLIANCE                                   │
│     Failure logs → 90 days hot (queryable) + 1 year cold (S3).    │
│     Security-relevant failure logs → 7 years (audit requirement,   │
│     Section 13.2).                                                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.2 Failure Logging Architecture

```
┌────────────────────────────────────────────────────────────────────────────────┐
│                     Failure Logging Data Flow                                   │
│                                                                                │
│  Application Pods (all services)                                                │
│  ┌──────────────────────────────────────────────────────────────────────────┐ │
│  │  Structured Logger (per-service SDK library)                              │ │
│  │                                                                            │ │
│  │  Application code:                                                         │ │
│  │    try { processDocument(doc) }                                            │ │
│  │    catch (err) {                                                           │ │
│  │      logger.failure({                                                     │ │
│  │        category: "PROCESSING_ERROR",                                      │ │
│  │        severity: "error",                                                 │ │
│  │        component: "ml_worker",                                            │ │
│  │        operation: "ocr_inference",                                        │ │
│  │        document_id: doc.id,                                               │ │
│  │        tenant_id: doc.tenant_id,                                          │ │
│  │        trace_id: ctx.traceId,                                             │ │
│  │        error_code: "ML_INFERENCE_TIMEOUT",                                │ │
│  │        error_message: err.message,         // redacted if needed          │ │
│  │        retry_count: ctx.retryCount,                                       │ │
│  │        is_terminal: false,                  // will be retried            │ │
│  │        metadata: { model_version: "v3.2", page_num: 42,                   │ │
│  │                     gpu_id: "gpu-0", inference_ms: 30000 }               │ │
│  │      });                                                                  │ │
│  │    }                                                                      │ │
│  │                                                                            │ │
│  │  Output: JSON to stdout (12-factor app — containers log to stdout)         │ │
│  └───────────────────────────────┬──────────────────────────────────────────┘ │
│                                   │                                            │
│  ┌───────────────────────────────▼──────────────────────────────────────────┐ │
│  │  Log Collector (DaemonSet on every node)                                   │ │
│  │                                                                            │ │
│  │  ┌──────────────────────────────────────────────────────────────────┐    │ │
│  │  │  Fluentbit / Vector (lightweight agent, ~50MB RAM per node)      │    │ │
│  │  │                                                                    │    │ │
│  │  │  1. Tail pod stdout logs (via container runtime log files)        │    │ │
│  │  │  2. Parse JSON (structured logs) — text lines get wrapped in     │    │ │
│  │  │     {"raw": "..."} with pod metadata attached                    │    │ │
│  │  │  3. Enrich: add k8s metadata (pod_name, namespace, node,          │    │ │
│  │  │     container, labels — especially service_name and version)     │    │ │
│  │  │  4. Apply PII redaction filters:                                  │    │ │
│  │  │     - Regex mask: email, IP, JWT tokens, API keys               │    │ │
│  │  │     - field blocklist: never forward request_body, file_content │    │ │
│  │  │  5. Route by log type:                                           │    │ │
│  │  │                                                                    │    │ │
│  │  │     ┌───────────────────────────────────────────────────────┐   │    │ │
│  │  │     │ category == "failure" OR level ∈ {error, fatal}       │   │    │ │
│  │  │     │   → Kafka topic: logs.failures                       │   │    │ │
│  │  │     │   → ALSO to: Kafka topic: logs.all (for full search) │   │    │ │
│  │  │     ├───────────────────────────────────────────────────────┤   │    │ │
│  │  │     │ category == "audit" OR category == "security"         │   │    │ │
│  │  │     │   → Kafka topic: logs.audit                          │   │    │ │
│  │  │     │   → ALSO to: logs.all                                │   │    │ │
│  │  │     ├───────────────────────────────────────────────────────┤   │    │ │
│  │  │     │ All other logs (info, debug, warn)                   │   │    │ │
│  │  │     │   → Kafka topic: logs.all                            │   │    │ │
│  │  │     └───────────────────────────────────────────────────────┘   │    │ │
│  │  │                                                                    │    │ │
│  │  │  Local buffer: 100MB disk buffer per node. If Kafka               │    │ │
│  │  │  unreachable, buffer locally. Alert on buffer > 80% full.         │    │ │
│  │  └──────────────────────────────────────────────────────────────────┘    │ │
│  └──────────────────────────────────────────────────────────────────────────┘ │
│                                         │                                     │
│              ┌──────────────────────────┼──────────────────────────┐          │
│              │                          │                          │          │
│              ▼                          ▼                          ▼          │
│  ┌──────────────────────┐  ┌──────────────────────┐  ┌──────────────────────┐│
│  │ logs.failures (Kafka) │  │ logs.audit (Kafka)    │  │ logs.all (Kafka)     ││
│  │                       │  │                       │  │                      ││
│  │ Consumers:            │  │ Consumers:            │  │ Consumers:           ││
│  │ ┌───────────────────┐│  │ ┌───────────────────┐│  │ ┌──────────────────┐ ││
│  │ │ Failure Aggregator ││  │ │ Audit Indexer      ││  │ │ Elasticsearch    │ ││
│  │ │ (correlate, alert, ││  │ │ (append-only S3    ││  │ │ / Loki Indexer   │ ││
│  │ │  DB write, tenant  ││  │ │  with Object Lock  ││  │ │ (general-purpose │ ││
│  │ │  notification)     ││  │ │  + ES for search)  ││  │ │  log search)     │ ││
│  │ └───────────────────┘│  │ └───────────────────┘│  │ └──────────────────┘ ││
│  │ ┌───────────────────┐│  │                       │  │ ┌──────────────────┐ ││
│  │ │ Alert Router       ││  │                       │  │ │ Cold Storage      │ ││
│  │ │ (PagerDuty,        ││  │                       │  │ │ (S3 after 90d)   │ ││
│  │ │  OpsGenie, Slack)  ││  │                       │  │ │                  │ ││
│  │ └───────────────────┘│  │                       │  │ └──────────────────┘ ││
│  └──────────────────────┘  └──────────────────────┘  └──────────────────────┘│
│                                                                                │
│  ┌──────────────────────────────────────────────────────────────────────────┐ │
│  │  Failure-Specific Stores                                                   │ │
│  │                                                                            │ │
│  │  ┌─────────────────────┐  ┌────────────────────┐  ┌──────────────────┐   │ │
│  │  │ PostgreSQL           │  │ Elasticsearch       │  │ S3 (cold archive) │   │ │
│  │  │ failure_events table │  │ failures-* index    │  │ logs/failures/    │   │ │
│  │  │ (queryable by API,   │  │ (full-text search,  │  │ {year}/{month}/   │   │ │
│  │  │  tenant dashboard)   │  │  operator dashboards)│ │ (Parquet, 1yr)   │   │ │
│  │  └─────────────────────┘  └────────────────────┘  └──────────────────┘   │ │
│  └──────────────────────────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────────────────────────┘
```

---

## E.3 Structured Failure Event Schema

Every failure in the system — from a 5xx API response to a GPU OOM kill to a webhook delivery timeout — produces an event conforming to this schema. The schema is versioned, validated at emission time, and backwards-compatible across versions.

### E.3.1 Canonical Failure Event

```json
{
  "schema_version": "1.0",
  "event_id": "fail_01HQXP8A2B3C4D5E6F7G8H9J0K",
  "timestamp": "2026-02-26T14:32:07.842Z",

  "severity": "error",
  "category": "PROCESSING_ERROR",

  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "parent_span_id": "a2fb4a1d1a96d312",

  "source": {
    "service": "ml-worker",
    "version": "2.14.3",
    "instance": "ml-worker-7b9c4d-x2k9p",
    "node": "ip-10-0-11-42.ec2.internal",
    "az": "us-east-1a",
    "namespace": "production",
    "container": "ocr-worker"
  },

  "tenant": {
    "tenant_id": "tnt_456def",
    "tier": "pro"
  },

  "resource": {
    "type": "document",
    "document_id": "doc_789abc",
    "page_num": 42,
    "pipeline_stage": "ml_processing",
    "pipeline_substage": "ocr_inference"
  },

  "error": {
    "code": "ML_INFERENCE_TIMEOUT",
    "classification": "transient",
    "message": "OCR inference exceeded 30s timeout on page 42",
    "root_cause": "gpu_saturation",
    "exception_type": "TimeoutError",
    "stack_hash": "a1b2c3d4",
    "stack_trace_ref": "s3://logs-stack-traces/2026/02/26/a1b2c3d4.txt"
  },

  "context": {
    "retry_count": 1,
    "max_retries": 3,
    "is_terminal": false,
    "will_retry_at": "2026-02-26T14:32:37.842Z",
    "queue_name": "ocr-page-tasks",
    "message_id": "msg_abc123",
    "message_receive_count": 2
  },

  "impact": {
    "user_visible": false,
    "data_loss_risk": "none",
    "blast_radius": "single_page",
    "degradation_type": "latency",
    "slo_affected": "SLO3_processing_latency"
  },

  "timing": {
    "operation_started_at": "2026-02-26T14:31:37.000Z",
    "operation_duration_ms": 30842,
    "time_in_queue_ms": 4200
  },

  "infrastructure": {
    "gpu_id": "gpu-0",
    "gpu_memory_used_mb": 22400,
    "gpu_memory_total_mb": 24576,
    "gpu_utilization_pct": 98,
    "model_version": "ocr_v3.2",
    "triton_queue_depth": 47
  }
}
```

### E.3.2 Field Reference

| Field Group | Field | Required | Purpose |
|---|---|---|---|
| **Identity** | `event_id` | Yes | Globally unique, ULID (time-sortable). Deduplication key. |
| | `timestamp` | Yes | ISO-8601 UTC, millisecond precision. |
| | `schema_version` | Yes | For schema evolution. Consumers ignore unknown fields. |
| **Classification** | `severity` | Yes | `warning` / `error` / `fatal`. Drives alert routing. |
| | `category` | Yes | Enum. See §E.4. Machine-parseable failure domain. |
| **Correlation** | `trace_id` | Yes | W3C Trace Context. Links to distributed trace (Jaeger). |
| | `span_id` | Yes | The operation that failed. |
| | `parent_span_id` | No | For nested failures (retry within a retry). |
| **Source** | `source.service` | Yes | Which microservice emitted this. Enum, validated. |
| | `source.version` | Yes | Deployment version. Critical for "did this start after deploy X?" |
| | `source.instance` | Yes | Pod name. Which specific replica. |
| | `source.node` / `source.az` | Yes | Infrastructure location. For AZ-correlated failures. |
| **Tenant** | `tenant.tenant_id` | No | Null for infrastructure-only failures (node OOM, Kafka broker). |
| | `tenant.tier` | No | For priority routing of alerts. |
| **Resource** | `resource.document_id` | No | The document being processed when failure occurred. |
| | `resource.pipeline_stage` | No | Where in the pipeline: `upload`, `validation`, `ml_processing`, `extraction`, `webhook_delivery`. |
| **Error** | `error.code` | Yes | Machine-parseable enum from §E.4. Stable across versions. |
| | `error.classification` | Yes | `transient` / `permanent` / `unknown`. Drives retry vs DLQ. |
| | `error.root_cause` | No | Higher-level category: `gpu_saturation`, `network`, `bad_input`, `bug`, `dependency_down`. |
| | `error.stack_hash` | No | SHA-256 of normalized stack trace. Groups identical errors. |
| | `error.stack_trace_ref` | No | S3 pointer to full stack trace (never inline — traces can be 100KB). |
| **Context** | `context.retry_count` | No | Current retry attempt number. |
| | `context.is_terminal` | Yes | True if this failure will NOT be retried. **Terminal failures are the highest-priority signals.** |
| **Impact** | `impact.user_visible` | Yes | Can the tenant observe this failure right now? |
| | `impact.data_loss_risk` | Yes | `none` / `possible` / `confirmed`. Drives P0 response. |
| | `impact.blast_radius` | Yes | `single_page` / `single_document` / `single_tenant` / `all_tenants` / `infrastructure`. |
| | `impact.slo_affected` | No | Which SLO (Section 6.1) this failure may burn budget for. |
| **Timing** | `timing.*` | No | Duration metrics for slow-failure diagnosis. |
| **Infrastructure** | `infrastructure.*` | No | Free-form per-service metadata. GPU metrics, queue depth, connection pool state. |

### E.3.3 What is Deliberately NOT in the Event

| Excluded | Reason |
|---|---|
| File contents, raw bytes | Sensitive, huge. Use `document_id` to look up the file. |
| User PII (email, name, IP in most cases) | GDPR. Use `tenant_id` to look up tenant info in a separate, access-controlled system. |
| Full stack traces inline | Can be 100KB+. Would bloat Kafka/ES. Stored as S3 reference, loaded on-demand. |
| API request/response bodies | May contain sensitive document content. Reference via `trace_id` → Jaeger spans if needed. |
| Database connection strings, credentials | Security. Never log secrets. Logger SDK has a deny-list that blocks known secret field names. |

---

## E.4 Failure Category Taxonomy

Every `error.code` belongs to exactly one `category`. The taxonomy is the master list of **everything that can go wrong** across the platform.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                  Failure Category Taxonomy                                     │
│                                                                               │
│  UPLOAD_ERRORS                                                                │
│  ├── UPLOAD_CHECKSUM_MISMATCH         Integrity check failed (Gate 0)         │
│  ├── UPLOAD_SIZE_EXCEEDED             File larger than tenant limit            │
│  ├── UPLOAD_PRESIGNED_URL_EXPIRED     Client used expired URL                 │
│  ├── UPLOAD_PRESIGNED_URL_GENERATION  S3 API failed to create URL             │
│  ├── UPLOAD_MULTIPART_INCOMPLETE      Client abandoned mid-upload             │
│  ├── UPLOAD_S3_WRITE_FAILURE          S3 returned 5xx during upload           │
│  ├── UPLOAD_RATE_LIMITED              Tenant hit upload rate limit (429)       │
│  └── UPLOAD_BACKPRESSURE_THROTTLED    System overloaded, new uploads rejected │
│                                                                               │
│  VALIDATION_ERRORS                                                            │
│  ├── VALIDATION_FORMAT_UNSUPPORTED    Detected type not in whitelist (Gate 1) │
│  ├── VALIDATION_TYPE_MISMATCH         Declared ≠ detected type (Gate 1)       │
│  ├── VALIDATION_POLYGLOT_DETECTED     Multi-format file (Gate 1)              │
│  ├── VALIDATION_MALWARE_DETECTED      AV engine match (Gate 2)               │
│  ├── VALIDATION_YARA_MATCH            YARA rule match (Gate 2)                │
│  ├── VALIDATION_SCANNER_TIMEOUT       AV engine timed out → fail closed       │
│  ├── VALIDATION_STRUCTURE_INVALID     Parse failure in sandbox (Gate 3)        │
│  ├── VALIDATION_DANGEROUS_FEATURE     JS/macro/launch action (Gate 3)         │
│  ├── VALIDATION_SANDBOX_KILLED        Parser hit resource limit (Gate 3)      │
│  ├── VALIDATION_DECOMPRESSION_BOMB    Zip/image bomb detected (Gate 3)        │
│  └── VALIDATION_CDR_FAILED            Reconstruction failed (Gate 4)          │
│                                                                               │
│  ML_PROCESSING_ERRORS                                                         │
│  ├── ML_INFERENCE_TIMEOUT             Model inference exceeded time limit     │
│  ├── ML_INFERENCE_ERROR               Model returned error (bad input shape)  │
│  ├── ML_GPU_OOM                       GPU out of memory during inference      │
│  ├── ML_MODEL_LOAD_FAILED             Triton could not load model version     │
│  ├── ML_PREPROCESSING_FAILED          Image decode / page render failure      │
│  ├── ML_PAGE_FAILED                   Individual page permanently failed      │
│  ├── ML_DOCUMENT_THRESHOLD_EXCEEDED   Too many pages failed (>5% threshold)   │
│  ├── ML_TRITON_UNAVAILABLE            Inference server unreachable            │
│  └── ML_CIRCUIT_BREAKER_OPEN          Inference dependency circuit open       │
│                                                                               │
│  EXTRACTION_ERRORS                                                            │
│  ├── EXTRACTION_SCHEMA_NOT_FOUND      No matching schema for document type    │
│  ├── EXTRACTION_BINDING_TIMEOUT       DSL evaluation exceeded time limit      │
│  ├── EXTRACTION_NORMALIZATION_FAILED  Value could not be parsed to type       │
│  ├── EXTRACTION_RULE_TIMEOUT          CEL evaluation exceeded time limit      │
│  ├── EXTRACTION_RULE_FAILED           Business rule severity=error failed     │
│  ├── EXTRACTION_ML_ARTIFACTS_MISSING  Cached ML outputs not in S3             │
│  ├── EXTRACTION_DB_WRITE_FAILED       PostgreSQL commit failed                │
│  └── EXTRACTION_OUTBOX_RELAY_FAILED   Async fan-out (S3/ES/Kafka) failed      │
│                                                                               │
│  WEBHOOK_ERRORS                                                               │
│  ├── WEBHOOK_DELIVERY_TIMEOUT         Endpoint didn't respond in time         │
│  ├── WEBHOOK_DELIVERY_HTTP_4XX        Client error from endpoint              │
│  ├── WEBHOOK_DELIVERY_HTTP_5XX        Server error from endpoint              │
│  ├── WEBHOOK_DELIVERY_TLS_ERROR       Certificate validation failed           │
│  ├── WEBHOOK_DELIVERY_DNS_FAILED      Endpoint hostname unresolvable          │
│  ├── WEBHOOK_DELIVERY_CONN_REFUSED    TCP connection refused                  │
│  ├── WEBHOOK_CIRCUIT_BREAKER_OPEN     Endpoint circuit breaker open           │
│  ├── WEBHOOK_RETRY_EXHAUSTED          All retries failed → DLQ               │
│  └── WEBHOOK_SSRF_BLOCKED             Internal address detected, blocked      │
│                                                                               │
│  INFRASTRUCTURE_ERRORS                                                        │
│  ├── INFRA_DATABASE_FAILOVER          PostgreSQL primary failover triggered   │
│  ├── INFRA_DATABASE_CONN_EXHAUSTED    Connection pool saturated              │
│  ├── INFRA_DATABASE_REPLICATION_LAG   Replica lag exceeds threshold           │
│  ├── INFRA_REDIS_NODE_FAILURE         Redis cluster node lost                 │
│  ├── INFRA_REDIS_OOM                  Redis memory limit reached              │
│  ├── INFRA_KAFKA_BROKER_DOWN          Kafka broker unavailable                │
│  ├── INFRA_KAFKA_PRODUCE_FAILED       Failed to publish message              │
│  ├── INFRA_SQS_SEND_FAILED           Failed to enqueue message              │
│  ├── INFRA_S3_UNAVAILABLE            S3 returned 503                         │
│  ├── INFRA_S3_ACCESS_DENIED          IAM/bucket policy misconfiguration      │
│  ├── INFRA_K8S_POD_OOM_KILLED        Container killed by OOM killer          │
│  ├── INFRA_K8S_POD_EVICTED           Node pressure eviction                  │
│  ├── INFRA_K8S_NODE_NOT_READY        Node became NotReady                    │
│  ├── INFRA_SPOT_TERMINATION          Spot instance 2-min termination notice  │
│  ├── INFRA_DNS_RESOLUTION_FAILED     Internal service DNS failure            │
│  ├── INFRA_TEMPORAL_UNAVAILABLE      Workflow engine unreachable             │
│  └── INFRA_CERTIFICATE_EXPIRY        mTLS / TLS cert near or past expiry     │
│                                                                               │
│  SECURITY_ERRORS                                                              │
│  ├── SECURITY_AUTH_FAILED             JWT validation / API key invalid        │
│  ├── SECURITY_RATE_LIMIT_BYPASS       Suspected rate-limit evasion           │
│  ├── SECURITY_TENANT_ISOLATION        Cross-tenant data access attempt        │
│  ├── SECURITY_PRESIGNED_URL_ABUSE     Tampered or shared presigned URL        │
│  ├── SECURITY_WEBHOOK_SSRF            Webhook URL targets internal network   │
│  ├── SECURITY_MESSAGE_INJECTION       SQS message failed origin validation    │
│  ├── SECURITY_SCANNER_STALE           AV signatures > 48h old                 │
│  └── SECURITY_SANDBOX_ESCAPE_ATTEMPT  Anomalous syscall from sandbox          │
│                                                                               │
│  CLIENT_ERRORS (tenant-caused, informational)                                 │
│  ├── CLIENT_INVALID_REQUEST           Malformed API request (400)             │
│  ├── CLIENT_FORBIDDEN                 Insufficient permissions (403)          │
│  ├── CLIENT_NOT_FOUND                 Resource doesn't exist (404)            │
│  ├── CLIENT_SCHEMA_INVALID            Tenant's extraction schema has errors   │
│  └── CLIENT_WEBHOOK_ENDPOINT_INVALID  Endpoint fails verification challenge   │
└──────────────────────────────────────────────────────────────────────────────┘
```

### E.4.1 Error Classification Semantics

| Classification | Meaning | System Response | Logging Behavior |
|---|---|---|---|
| **transient** | Temporary condition expected to resolve. Network blip, brief overload, transient 503. | Retry with backoff. | Log at `warning` on first occurrence. Escalate to `error` after max retries. |
| **permanent** | Will never succeed with the same input. Corrupt file, unsupported format, malware detected. | Route to DLQ or mark as FAILED. No retry. | Log at `error` immediately. Terminal. |
| **unknown** | Cannot determine if transient or permanent. Unexpected exception, library crash. | Retry (treat as transient). After 3 retries, treat as permanent. | Log at `error`. Include `stack_hash` for grouping. |

---

## E.5 Failure Correlation Engine

### E.5.1 Trace-Based Correlation

```
┌──────────────────────────────────────────────────────────────────┐
│              End-to-End Trace for a Single Document               │
│                                                                    │
│  trace_id: 4bf92f3577b34da6a3ce929d0e0e4736                       │
│                                                                    │
│  Upload API    ├──── span: presigned_url_gen [200ms] ✓            │
│                │                                                   │
│  S3 Upload     ├──── span: multipart_upload [45s] ✓               │
│                │                                                   │
│  Validation    ├──── span: gate_0_integrity [40ms] ✓              │
│                ├──── span: gate_1_type [95ms] ✓                   │
│                ├──── span: gate_2_malware [8s] ✓                  │
│                ├──── span: gate_3_structural [12s] ✓              │
│                │                                                   │
│  ML Pipeline   ├──── span: preprocessing [5s] ✓                  │
│                ├──── span: ocr_page_42 [30s] ✗ TIMEOUT             │
│                │     └─── failure_event: ML_INFERENCE_TIMEOUT      │
│                ├──── span: ocr_page_42_retry1 [25s] ✓             │
│                ├──── span: nlp_all_pages [18s] ✓                  │
│                │                                                   │
│  Extraction    ├──── span: schema_mapping [2s] ✓                  │
│                ├──── span: normalization [1s] ⚠                   │
│                │     └─── failure_event: EXTRACTION_NORM_FAILED    │
│                │           (issue_date ambiguous, fallback used)   │
│                ├──── span: persistence [500ms] ✓                  │
│                │                                                   │
│  Webhook       ├──── span: delivery_attempt_1 [200ms] ✓          │
│                                                                    │
│  RESULT: 1 transient ML timeout (retried OK),                      │
│          1 normalization warning (user-visible in extraction),      │
│          document COMPLETED with warnings.                         │
│                                                                    │
│  All failure events share trace_id → one query shows the full      │
│  failure history for this document across all services.             │
└──────────────────────────────────────────────────────────────────┘
```

### E.5.2 Failure Aggregation (Stack Hash Grouping)

Individual failure events are grouped into **failure clusters** for operator triage. Without grouping, a single bug affecting 10,000 documents produces 10,000 alerts — unusable.

```
┌──────────────────────────────────────────────────────────────────┐
│              Failure Aggregation Pipeline                          │
│                                                                    │
│  Kafka topic: logs.failures                                        │
│       │                                                            │
│       ▼                                                            │
│  ┌──────────────────────────────────────────────────────────┐     │
│  │  Failure Aggregator Service                               │     │
│  │                                                            │     │
│  │  Window: 5 minutes (tumbling)                              │     │
│  │                                                            │     │
│  │  Group by: (error.code, error.stack_hash, source.service,  │     │
│  │            source.version)                                 │     │
│  │                                                            │     │
│  │  Per group, compute:                                       │     │
│  │    count             — number of events in window          │     │
│  │    unique_documents  — distinct document_ids affected       │     │
│  │    unique_tenants    — distinct tenant_ids affected         │     │
│  │    first_seen        — earliest timestamp in group          │     │
│  │    terminal_count    — events where is_terminal = true      │     │
│  │    sample_event_ids  — 3 representative event_ids (for     │     │
│  │                        operator to click through)          │     │
│  │                                                            │     │
│  │  Output: failure_summary per group per window               │     │
│  └────────────────────────────┬─────────────────────────────┘     │
│                                │                                   │
│               ┌────────────────┼────────────────────┐              │
│               ▼                ▼                    ▼              │
│  ┌─────────────────┐ ┌────────────────┐ ┌─────────────────────┐  │
│  │ PostgreSQL       │ │ Alert Router   │ │ Tenant Notification │  │
│  │ failure_summaries│ │                │ │ Service             │  │
│  │ (operator query) │ │ Threshold eval │ │                     │  │
│  └─────────────────┘ │ per §E.6       │ │ If user_visible     │  │
│                       │ → PagerDuty    │ │ → tenant dashboard  │  │
│                       │ → Slack        │ │ → webhook event     │  │
│                       │ → OpsGenie     │ │   (if subscribed)   │  │
│                       └────────────────┘ └─────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### E.5.3 Failure Timeline Reconstruction

Operators investigating an incident need a timeline view: "what failed, in what order, across which services?"

```
Query: GET /internal/failures?trace_id=4bf92f...&expand=timeline

Response:
{
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "document_id": "doc_789abc",
  "tenant_id": "tnt_456def",
  "pipeline_outcome": "completed_with_warnings",

  "timeline": [
    {
      "timestamp": "2026-02-26T14:31:37.000Z",
      "stage": "ml_processing",
      "event": "ML_INFERENCE_TIMEOUT",
      "severity": "warning",
      "detail": "OCR page 42 timed out (30s). Transient. Retry scheduled.",
      "resolved": true,
      "resolved_at": "2026-02-26T14:32:42.000Z"
    },
    {
      "timestamp": "2026-02-26T14:33:15.000Z",
      "stage": "extraction",
      "event": "EXTRACTION_NORMALIZATION_FAILED",
      "severity": "warning",
      "detail": "issue_date ambiguous (01/02/2026). Fallback to en-US.",
      "resolved": false,
      "user_visible": true
    }
  ],

  "linked_traces": {
    "jaeger_url": "https://jaeger.internal/trace/4bf92f3577b34da6a3ce929d0e0e4736",
    "grafana_dashboard": "https://grafana.internal/d/doc-pipeline?doc_id=doc_789abc"
  }
}
```

---

## E.6 Alert Routing & Escalation

### E.6.1 Alert Routing Matrix

```
┌────────────────────────────────────────────────────────────────────────────┐
│              Alert Routing Decision Tree                                     │
│                                                                             │
│  Failure event arrives at Alert Router                                       │
│       │                                                                     │
│       ├─── impact.blast_radius == "infrastructure"                           │
│       │    OR impact.blast_radius == "all_tenants"                           │
│       │    ─────────────────────────────────────────                         │
│       │    Severity: P1                                                      │
│       │    Route to: PagerDuty (on-call SRE), #incidents Slack               │
│       │    SLA: ack in 5 min, resolve or mitigate in 30 min                  │
│       │                                                                     │
│       ├─── category == "SECURITY_*"                                          │
│       │    ─────────────────────────────────────────                         │
│       │    Severity: P1 if blast_radius > single_document                    │
│       │              P2 otherwise                                            │
│       │    Route to: Security team Slack + PagerDuty (if P1)                 │
│       │                                                                     │
│       ├─── impact.data_loss_risk == "confirmed"                              │
│       │    ─────────────────────────────────────────                         │
│       │    Severity: P0                                                      │
│       │    Route to: VP Engineering + SRE on-call + incident channel         │
│       │    SLA: all hands, war room within 15 min                            │
│       │                                                                     │
│       ├─── Aggregated: same error.code count > threshold in 5-min window     │
│       │    ─────────────────────────────────────────                         │
│       │    Thresholds (from §E.6.2 table below)                              │
│       │                                                                     │
│       ├─── is_terminal == true AND impact.user_visible == true               │
│       │    ─────────────────────────────────────────                         │
│       │    Route to: tenant notification service                             │
│       │    (dashboard entry + optional webhook event)                        │
│       │                                                                     │
│       └─── is_terminal == false (transient, will retry)                      │
│            ─────────────────────────────────────────                         │
│            No alert. Logged for metrics and dashboards only.                 │
│            Alert fires only if retry eventually fails (becomes terminal).    │
└────────────────────────────────────────────────────────────────────────────┘
```

### E.6.2 Aggregated Alert Thresholds

| Error Category | Count Threshold (5 min) | Unique Tenants Threshold | Severity | Channel |
|---|---|---|---|---|
| `ML_GPU_OOM` | > 10 | > 1 | P2 | SRE Slack + OpsGenie |
| `ML_INFERENCE_TIMEOUT` | > 50 | > 5 | P2 | SRE Slack |
| `ML_TRITON_UNAVAILABLE` | > 5 | any | P1 | PagerDuty |
| `INFRA_DATABASE_FAILOVER` | > 0 | N/A | P1 | PagerDuty + #incidents |
| `INFRA_DATABASE_CONN_EXHAUSTED` | > 10 | any | P1 | PagerDuty |
| `INFRA_K8S_POD_OOM_KILLED` | > 5 | any | P2 | SRE Slack |
| `INFRA_SPOT_TERMINATION` | > 10 | N/A | P2 | SRE Slack (expected, verify scaling) |
| `VALIDATION_MALWARE_DETECTED` | > 50 | > 3 | P2 | Security Slack |
| `VALIDATION_SANDBOX_KILLED` | > 20 (1% rate) | > 1 | P1 | Security PagerDuty |
| `SECURITY_TENANT_ISOLATION` | > 0 | any | P0 | Security PagerDuty + VP Eng |
| `WEBHOOK_RETRY_EXHAUSTED` | > 100 | > 10 | P2 | SRE Slack |
| `EXTRACTION_DB_WRITE_FAILED` | > 5 | any | P1 | PagerDuty (likely DB issue) |
| Any `error` severity | > 500 total | > 50 | P1 | PagerDuty (something is broadly wrong) |

### E.6.3 Alert Deduplication and Suppression

```
┌──────────────────────────────────────────────────────────────────┐
│              Alert Deduplication Rules                             │
│                                                                    │
│  Problem: INFRA_DATABASE_FAILOVER causes a cascade:                │
│    → INFRA_DATABASE_CONN_EXHAUSTED (connection pool errors)        │
│    → EXTRACTION_DB_WRITE_FAILED (extraction can't commit)          │
│    → ML_INFERENCE_TIMEOUT (workers waiting for DB, blocking GPU)   │
│  If all fire independently → 4 P1 alerts for 1 root cause.        │
│                                                                    │
│  Solution: Causal suppression rules:                               │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  IF INFRA_DATABASE_FAILOVER active (last 10 min):           │  │
│  │    SUPPRESS: INFRA_DATABASE_CONN_EXHAUSTED                   │  │
│  │    SUPPRESS: EXTRACTION_DB_WRITE_FAILED                      │  │
│  │    ANNOTATE on primary alert: "cascading failures expected   │  │
│  │    until failover completes"                                 │  │
│  │                                                              │  │
│  │  IF INFRA_KAFKA_BROKER_DOWN active:                          │  │
│  │    SUPPRESS: INFRA_KAFKA_PRODUCE_FAILED                      │  │
│  │    SUPPRESS: WEBHOOK_RETRY_EXHAUSTED (webhook events          │  │
│  │             can't flow)                                      │  │
│  │    SUPPRESS: EXTRACTION_OUTBOX_RELAY_FAILED                  │  │
│  │                                                              │  │
│  │  IF INFRA_SPOT_TERMINATION rate > 10/5min:                   │  │
│  │    SUPPRESS individual ML_* failures for 2 min               │  │
│  │    ANNOTATE: "spot termination wave — autoscaler responding" │  │
│  │                                                              │  │
│  │  IF SECURITY_SCANNER_STALE active:                           │  │
│  │    SUPPRESS: VALIDATION_SCANNER_TIMEOUT (expected if          │  │
│  │             signatures are being force-updated)              │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Same-alert dedup: identical (error.code, source.service) alerts   │
│  within 15 min window are merged into a single alert with          │
│  updated count. Operator sees "ML_GPU_OOM: 47 occurrences"         │
│  not 47 individual pages.                                          │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.7 Tenant-Facing Failure Visibility

Tenants must know when their documents fail and why — but they must NOT see internal infrastructure details.

### E.7.1 Tenant Failure API & Dashboard

```
┌──────────────────────────────────────────────────────────────────┐
│              Tenant Failure Visibility                             │
│                                                                    │
│  API: GET /v1/documents/{doc_id}/failures                          │
│                                                                    │
│  Response (tenant-facing, redacted):                               │
│  {                                                                 │
│    "document_id": "doc_789abc",                                    │
│    "status": "completed_with_warnings",                            │
│    "failures": [                                                   │
│      {                                                             │
│        "stage": "extraction",                                      │
│        "field": "issue_date",                                      │
│        "code": "AMBIGUOUS_VALUE",                                  │
│        "message": "Date format could not be determined with high   │
│                    confidence. The value '01/02/2026' was           │
│                    interpreted as January 2, 2026 (US format).",   │
│        "severity": "warning",                                      │
│        "remediation": "You can correct this in the review queue    │
│                        or add a locale_hint to your extraction      │
│                        schema.",                                   │
│        "occurred_at": "2026-02-26T14:33:15.000Z"                   │
│      }                                                             │
│    ],                                                              │
│    "processing_timeline": [                                        │
│      {"stage": "upload",      "status": "success", "duration_ms": 45000},
│      {"stage": "validation",  "status": "success", "duration_ms": 21000},
│      {"stage": "ml_processing","status": "success","duration_ms": 120000},
│      {"stage": "extraction",  "status": "warning", "duration_ms": 4500},
│      {"stage": "notification","status": "success", "duration_ms": 200}
│    ]                                                               │
│  }                                                                 │
│                                                                    │
│  WHAT TENANTS SEE:                                                 │
│  ✓ Which stage failed                                              │
│  ✓ Tenant-friendly error code + message                            │
│  ✓ Remediation suggestions (actionable)                            │
│  ✓ Processing timeline (latency visibility)                        │
│                                                                    │
│  WHAT TENANTS DON'T SEE:                                           │
│  ✗ Internal error codes (ML_INFERENCE_TIMEOUT)                     │
│  ✗ Infrastructure details (pod name, node, GPU ID)                 │
│  ✗ Stack traces                                                    │
│  ✗ Internal retry history (they see the outcome, not the journey)  │
│  ✗ Other tenants' failure data                                     │
│                                                                    │
│  Mapping: internal code → tenant code is maintained in a            │
│  translation table. Internal codes are stable; tenant messages      │
│  can be improved without changing the logging system.               │
└──────────────────────────────────────────────────────────────────┘
```

### E.7.2 Tenant Error Code Mapping

| Internal Code | Tenant Code | Tenant Message | Remediation |
|---|---|---|---|
| `UPLOAD_CHECKSUM_MISMATCH` | `FILE_CORRUPTED` | "The uploaded file appears to be corrupted. The file's checksum does not match." | "Please re-upload the file. If the issue persists, check your network connection." |
| `VALIDATION_MALWARE_DETECTED` | `FILE_REJECTED_SECURITY` | "This file was rejected because it contains content that violates our security policy." | "Ensure the file does not contain macros, scripts, or embedded executables." |
| `VALIDATION_FORMAT_UNSUPPORTED` | `FORMAT_NOT_SUPPORTED` | "The file format is not supported on your current plan." | "Supported formats: PDF, PNG, JPEG, TIFF. Contact support to add more." |
| `ML_DOCUMENT_THRESHOLD_EXCEEDED` | `PROCESSING_FAILED` | "We could not process enough of this document to produce a reliable result." | "The document may have unreadable pages. Try re-scanning at higher quality." |
| `EXTRACTION_RULE_FAILED` | `VALIDATION_RULE_FAILED` | "The extracted data did not pass your validation rules." | "Review the extraction in your dashboard to correct any issues." |
| `WEBHOOK_RETRY_EXHAUSTED` | `NOTIFICATION_FAILED` | "We were unable to deliver the notification to your webhook endpoint after multiple attempts." | "Check that your endpoint is reachable and responding with 2xx status codes." |
| `ML_INFERENCE_TIMEOUT` | *(not exposed)* | — | Transient. Retried internally. Tenant never sees this unless it becomes terminal. |
| `INFRA_*` | *(not exposed)* | — | Infrastructure failures are never exposed to tenants. If they cause a tenant-visible outcome, that outcome has its own tenant code. |

---

## E.8 Persistence & Retention

### E.8.1 Failure Event Storage Schema

```sql
-- Source of truth for failure events visible in the operator dashboard and
-- tenant API. Fed by the Failure Aggregator consumer from Kafka.
CREATE TABLE failure_events (
    event_id            CHAR(32) PRIMARY KEY,    -- ULID
    timestamp           TIMESTAMPTZ NOT NULL,
    severity            VARCHAR(8) NOT NULL,
    category            VARCHAR(48) NOT NULL,

    trace_id            CHAR(32),
    service             VARCHAR(32) NOT NULL,
    service_version     VARCHAR(24),
    instance            VARCHAR(64),
    az                  VARCHAR(16),

    tenant_id           UUID,
    document_id         UUID,
    pipeline_stage      VARCHAR(24),

    error_code          VARCHAR(48) NOT NULL,
    error_classification VARCHAR(12) NOT NULL,
    error_message       TEXT,                    -- redacted
    root_cause          VARCHAR(32),
    stack_hash          CHAR(8),
    stack_trace_s3_ref  VARCHAR(256),

    retry_count         SMALLINT,
    is_terminal         BOOLEAN NOT NULL,
    user_visible        BOOLEAN NOT NULL DEFAULT false,
    data_loss_risk      VARCHAR(12) NOT NULL DEFAULT 'none',
    blast_radius        VARCHAR(24) NOT NULL,
    slo_affected        VARCHAR(32),

    context_json        JSONB,                   -- timing, infra metadata
    tenant_error_code   VARCHAR(48),             -- mapped tenant-facing code
    tenant_message      TEXT,                    -- mapped tenant-facing message

    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
)
PARTITION BY RANGE (timestamp);

-- Monthly partitions (auto-created by pg_partman)
-- Hot: 0-90 days (queryable, SSD)
-- Drop after 90 days (cold copies in S3 by then)

CREATE INDEX idx_failures_tenant_doc ON failure_events (tenant_id, document_id)
    WHERE tenant_id IS NOT NULL;
CREATE INDEX idx_failures_trace ON failure_events (trace_id)
    WHERE trace_id IS NOT NULL;
CREATE INDEX idx_failures_code_time ON failure_events (error_code, timestamp DESC);
CREATE INDEX idx_failures_terminal ON failure_events (timestamp DESC)
    WHERE is_terminal = true;
CREATE INDEX idx_failures_stack ON failure_events (stack_hash, timestamp DESC)
    WHERE stack_hash IS NOT NULL;

-- Aggregated summaries for dashboards (materialized by aggregator)
CREATE TABLE failure_summaries (
    summary_id          BIGSERIAL PRIMARY KEY,
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    error_code          VARCHAR(48) NOT NULL,
    stack_hash          CHAR(8),
    service             VARCHAR(32) NOT NULL,
    service_version     VARCHAR(24),

    event_count         INTEGER NOT NULL,
    terminal_count      INTEGER NOT NULL,
    unique_documents    INTEGER NOT NULL,
    unique_tenants      INTEGER NOT NULL,
    sample_event_ids    CHAR(32)[] NOT NULL,    -- up to 5

    first_seen          TIMESTAMPTZ NOT NULL,
    last_seen           TIMESTAMPTZ NOT NULL,

    alert_fired         BOOLEAN NOT NULL DEFAULT false,
    alert_severity      VARCHAR(4),

    UNIQUE (window_start, error_code, stack_hash, service, service_version)
);
CREATE INDEX idx_summaries_time ON failure_summaries (window_start DESC);
CREATE INDEX idx_summaries_code ON failure_summaries (error_code, window_start DESC);
```

### E.8.2 Stack Trace Storage

Full stack traces are stored in S3, not in the database or Elasticsearch, to avoid bloating hot storage:

```
┌──────────────────────────────────────────────────────────────────┐
│              Stack Trace Storage                                   │
│                                                                    │
│  S3 path: logs-stack-traces/{year}/{month}/{day}/{stack_hash}.txt  │
│                                                                    │
│  Content-addressable: stack_hash = SHA256(normalized(stack_trace)) │
│  → 10,000 occurrences of the SAME bug store ONE stack trace file   │
│  → massive deduplication (typical: 50 unique stacks/day out of     │
│    thousands of failure events)                                    │
│                                                                    │
│  Normalization before hashing:                                     │
│  - Remove line numbers (differ across deploys for same bug)        │
│  - Remove memory addresses                                         │
│  - Remove timestamps in log messages                               │
│  - Keep: function names, file paths, error messages                │
│                                                                    │
│  Access: operator clicks "view stack trace" in dashboard           │
│    → frontend fetches presigned URL from /internal/stack/{hash}    │
│    → S3 GetObject with 15-min presigned URL                        │
│    → displayed in-place in the failure detail view                 │
│                                                                    │
│  Retention: 90 days (matches failure_events hot retention)          │
│  S3 storage class: Standard (small files, frequent access)         │
│  Expected volume: ~1GB/month                                       │
└──────────────────────────────────────────────────────────────────┘
```

### E.8.3 Cold Archive

```
┌──────────────────────────────────────────────────────────────────┐
│              Failure Log Lifecycle                                 │
│                                                                    │
│  Age 0-90 days: HOT                                                │
│    PostgreSQL (failure_events, queryable)                           │
│    Elasticsearch (failures-* index, full-text searchable)          │
│    Grafana dashboards (real-time)                                  │
│                                                                    │
│  Age 90 days: TRANSITION TO COLD                                   │
│    1. Export month's partition to S3 as Parquet files               │
│       s3://logs-cold/failures/{year}/{month}/data.parquet          │
│    2. Register with AWS Athena as external table                   │
│       (queryable via SQL if needed for incident postmortems)       │
│    3. Drop PostgreSQL partition                                    │
│    4. Delete Elasticsearch index (ILM handles this)                │
│                                                                    │
│  Age 90 days - 1 year: COLD                                        │
│    S3 Standard-IA, Athena-queryable                                │
│    Used for: trend analysis, capacity planning, compliance          │
│                                                                    │
│  Age > 1 year: DELETE                                              │
│    Failure logs are operational, not compliance artifacts.          │
│    Audit trail (Section 13.2) covers the compliance requirement    │
│    at 7 years. Failure logs are supplementary.                     │
│                                                                    │
│  Exception: Security-category failure events (SECURITY_*)          │
│    → copied to audit log stream at emission time                   │
│    → retained for 7 years under audit trail policy                 │
│    → dual-path: operational (90d hot) + compliance (7yr cold)      │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.9 Dead-Letter Queue Monitoring

DLQs across the platform are a **critical failure signal** — a message in a DLQ means something permanently failed and needs human attention. The logging system treats DLQs as first-class failure sources.

```
┌──────────────────────────────────────────────────────────────────┐
│              DLQ Monitoring Architecture                           │
│                                                                    │
│  DLQs in the platform:                                             │
│  ┌─────────────────────────────────┬──────────────────────────┐   │
│  │  DLQ Name                        │  Source Queue             │   │
│  ├─────────────────────────────────┼──────────────────────────┤   │
│  │  validation-tasks-dlq            │  validation-tasks         │   │
│  │  ocr-page-tasks-dlq              │  ocr-page-tasks           │   │
│  │  nlp-page-tasks-dlq              │  nlp-page-tasks           │   │
│  │  extraction-tasks-dlq            │  extraction-tasks         │   │
│  │  webhook-delivery-fast-dlq       │  webhook-delivery-fast    │   │
│  │  webhook-delivery-slow-dlq       │  webhook-delivery-slow    │   │
│  │  extraction-outbox-dlq           │  extraction-outbox relay  │   │
│  └─────────────────────────────────┴──────────────────────────┘   │
│                                                                    │
│  DLQ Watcher (runs every 60s per DLQ):                             │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  1. SQS.GetQueueAttributes(ApproximateNumberOfMessages)      │  │
│  │                                                              │  │
│  │  2. IF count > 0:                                            │  │
│  │     a. Peek messages (ReceiveMessage, visibilityTimeout=0)   │  │
│  │        to extract document_id, tenant_id, error details      │  │
│  │     b. Emit failure_event per message:                        │  │
│  │        - category: derived from source queue                 │  │
│  │        - error.code: DLQ_ARRIVED_{queue_name}                │  │
│  │        - is_terminal: true                                   │  │
│  │        - impact.user_visible: true                           │  │
│  │     c. Update document status in DB to FAILED                │  │
│  │     d. Emit metric: dlq_messages_total{queue}                │  │
│  │                                                              │  │
│  │  3. IF count > threshold:                                    │  │
│  │     ┌────────────────┬────────────┬─────────────────────┐   │  │
│  │     │ DLQ              │ Threshold  │ Alert Severity      │   │  │
│  │     ├────────────────┼────────────┼─────────────────────┤   │  │
│  │     │ validation-*     │ > 10       │ P2 (possible attack)│   │  │
│  │     │ ocr-page-*       │ > 50       │ P2 (ML issue)       │   │  │
│  │     │ extraction-*     │ > 5        │ P1 (data path)      │   │  │
│  │     │ webhook-*        │ > 100      │ P2 (consumer issue) │   │  │
│  │     └────────────────┴────────────┴─────────────────────┘   │  │
│  │                                                              │  │
│  │  4. Dashboard: DLQ depth over time, per queue.               │  │
│  │     Zero-tolerance goal: DLQs should be empty.               │  │
│  │     Non-zero DLQ = action item on SRE daily review.          │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.10 Logging Pipeline Reliability

The logging pipeline itself can fail. These measures ensure that failures are not lost when the logging system is degraded.

```
┌──────────────────────────────────────────────────────────────────┐
│              Logging Pipeline Failure Handling                     │
│                                                                    │
│  LAYER 1: Application → Fluentbit (node-local)                     │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Risk: Fluentbit daemon crashes                              │  │
│  │  Mitigation:                                                 │  │
│  │  - Fluentbit runs as DaemonSet (K8s auto-restarts)           │  │
│  │  - Container runtime writes logs to /var/log/containers/     │  │
│  │    (persists across Fluentbit restart)                       │  │
│  │  - Fluentbit uses file position tracking (offsets in a DB    │  │
│  │    file) → picks up exactly where it left off after restart  │  │
│  │  - Liveness probe: Fluentbit health endpoint checked every   │  │
│  │    10s by kubelet                                            │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LAYER 2: Fluentbit → Kafka                                        │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Risk: Kafka cluster unavailable                             │  │
│  │  Mitigation:                                                 │  │
│  │  - Fluentbit local disk buffer: 100MB per node               │  │
│  │    (at ~1KB/event, holds ~100K events before filling)        │  │
│  │  - Backpressure: when buffer > 80%, Fluentbit pauses tailing │  │
│  │    but does NOT drop events (container log files on disk      │  │
│  │    are the ultimate buffer — K8s retains last 10MB per pod)  │  │
│  │  - Alert: buffer_utilization_pct > 80% → P2 (Kafka may      │  │
│  │    be down or slow)                                          │  │
│  │  - Recovery: when Kafka returns, Fluentbit drains buffer     │  │
│  │    at full speed. Events arrive late but none are lost.      │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LAYER 3: Kafka → Consumers (aggregator, ES indexer, etc.)         │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Risk: Consumer crashes or lags                              │  │
│  │  Mitigation:                                                 │  │
│  │  - Kafka retains log events for 7 days (retention policy)    │  │
│  │  - Consumer commits offsets only after successful processing │  │
│  │  - Crash → restart → resume from last committed offset       │  │
│  │  - Consumer lag metric: kafka_consumer_lag_seconds{group}     │  │
│  │  - Alert: lag > 5 min → P2 (consumers falling behind)        │  │
│  │  - Alert: lag > 30 min → P1 (failure aggregation is stale,   │  │
│  │    alerts may be delayed)                                    │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LAYER 4: Elasticsearch / PostgreSQL write failures                │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  Risk: ES cluster full, PG primary down                      │  │
│  │  Mitigation:                                                 │  │
│  │  - Consumer retries writes with backoff (60s between retries)│  │
│  │  - Events remain in Kafka (not lost)                         │  │
│  │  - Alert: write_failure_total > 0 (any write failure is      │  │
│  │    unusual and signals storage degradation)                  │  │
│  │  - ES: ILM proactively deletes old indices before disk full  │  │
│  │  - PG: failure_events is non-critical — if PG is down, the   │  │
│  │    platform has bigger problems (Section 6.3 failover)       │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  KEY INVARIANT:                                                    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  At no point in this chain is an event dropped silently.      │  │
│  │                                                              │  │
│  │  Application stdout → container log file (kernel buffer)      │  │
│  │  → Fluentbit disk buffer → Kafka (replicated, 7d retention)  │  │
│  │  → Consumer retry loop → final store (ES / PG / S3)          │  │
│  │                                                              │  │
│  │  If the ENTIRE chain is down simultaneously (catastrophic),   │  │
│  │  container log files on disk are the last resort:             │  │
│  │  recoverable by any log scraping tool after restoration.     │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.11 Operator Dashboard Requirements

```
┌──────────────────────────────────────────────────────────────────┐
│              Grafana Dashboard Hierarchy                           │
│                                                                    │
│  LEVEL 1: Executive Health (SRE lead, daily review)                │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  • SLO burn rate gauges (Section 6.1 SLOs)                   │  │
│  │  • Error budget remaining per SLO (% and absolute hours)     │  │
│  │  • Terminal failure rate (24h rolling, trend line)            │  │
│  │  • DLQ depth across all queues (should be zero)              │  │
│  │  • Active incidents count (from PagerDuty integration)       │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LEVEL 2: Failure Breakdown (SRE on-call, real-time)               │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  • Failure events per category (time series, 5-min buckets) │  │
│  │  • Top 10 error codes by count (table, clickable to detail) │  │
│  │  • Terminal vs transient ratio (are retries saving us?)      │  │
│  │  • Failure heatmap: error_code × service × time              │  │
│  │  • New error codes (first-seen-today highlight)              │  │
│  │  • Stack hash groups: top 5 by occurrence with sample links │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LEVEL 3: Per-Service Deep Dive (service owner, investigation)     │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  • Service: {dropdown}                                       │  │
│  │  • Error rate by version (did the latest deploy break it?)   │  │
│  │  • Failure events table with trace_id links to Jaeger        │  │
│  │  • Per-dependency circuit breaker state timeline              │  │
│  │  • Resource metrics aligned to failure spikes (CPU, mem,     │  │
│  │    GPU util, connection pool, queue depth — same time axis)  │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  LEVEL 4: Document Investigation (support engineer, per-ticket)    │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │  • Input: document_id or trace_id                            │  │
│  │  • Full pipeline timeline with failure events inline         │  │
│  │  • Link to Jaeger trace (spans + errors)                     │  │
│  │  • Link to document status in application DB                 │  │
│  │  • Tenant-visible vs internal failure events (side by side)  │  │
│  │  • Remediation actions (re-process, override, escalate)      │  │
│  └─────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## E.12 Cost Estimate (Logging Subsystem)

| Component | Sizing | Monthly Cost (us-east-1) |
|---|---|---|
| Kafka topics (logs.*) | 3 topics, 3 brokers (shared Kafka from main architecture) | ~$0 (marginal — Kafka already provisioned for webhooks/pipeline) |
| Fluentbit DaemonSet | ~80 nodes × ~50MB RAM per agent | ~$0 (negligible resource overhead) |
| Elasticsearch for failures index | Shared cluster (Appendix D) + dedicated failures-* indices (~50GB/month at 90d retention) | ~$300 (marginal on existing cluster) |
| PostgreSQL (failure_events, failure_summaries) | ~20GB/month, partitioned, on existing RDS | ~$5 (marginal on existing RDS) |
| S3 stack traces | ~1GB/month | ~$0.03 |
| S3 cold archive (Parquet) | ~50GB/year | ~$1.15 |
| Failure Aggregator pods | 3 × t3.medium | ~$90 |
| DLQ Watcher pod | 1 × t3.small | ~$15 |
| PagerDuty / OpsGenie licensing | Standard plan | ~$500 (org-wide, not per-subsystem) |
| **Total (incremental)** | | **~$910/month** |

Per-failure-event cost: ~$0.0000006 (essentially free — logging infrastructure is amortized across the platform).

---

## E.13 Key Design Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| **Structured JSON events** (not text logs) | Machine-parseable, queryable, aggregatable. Text logs require regex parsing at query time — fragile and slow. | Developers must use the structured logger SDK, not `printf`-style logging. Enforced by lint rules + CI checks. |
| **Kafka as log transport** (not direct-to-ES) | Decouples producers from consumers. Buffer during ES/PG outages. Multiple consumers (aggregator, ES, S3) from same stream. | Additional infrastructure component. Mitigated by sharing the existing Kafka cluster. |
| **Stack traces in S3** (not inline) | Deduplication via content-addressing. Keeps Kafka/ES/PG lean. | Extra S3 GET for operator viewing stack trace (adds ~100ms latency). |
| **Tenant-facing error codes are separate** from internal | Tenant messages can be improved without changing logging. Internal details never leak to tenants. | Mapping table must be maintained. New internal codes need tenant-facing counterparts (or explicit "not exposed" decision). |
| **Failure aggregator with causal suppression** | Prevents alert storms during cascading failures. Operators see 1 root-cause alert, not 50 symptoms. | Suppression rules must be maintained as architecture evolves. Incorrect rules can hide real failures. Mitigated by periodic rule review + unsuppressed events still stored for post-incident analysis. |
| **DLQs as first-class failure source** | DLQ messages represent permanent failures — the most critical signal. Zero-DLQ policy forces prompt resolution. | Watcher adds operational overhead. Justified because DLQ messages are the only failure type that gets NO automatic retry. |
| **Fire-and-forget from application** | Logging never blocks document processing. Logging pipeline failure does not degrade SLOs. | Slight risk of event loss during extreme failure (logging AND container disk AND Kafka all down simultaneously). Acceptable — at that point, the platform has much bigger problems. |
| **90-day hot / 1-year cold retention** | 90 days covers most incident investigations. Cold archive covers trend analysis and capacity planning. | Post-90-day queries require Athena (slower, pay-per-query). Justified because most investigations happen within days. |

---

## E.14 Summary

The failure logging subsystem ensures that **every failure across the entire platform** — from a corrupt upload to a GPU OOM to a webhook timeout — is captured, correlated, stored, and routed to the right audience.

| Layer | What It Does | Key Mechanism |
|---|---|---|
| **Structured Logger SDK** | Emits typed JSON failure events at the point of failure | Schema-validated events with trace_id, error taxonomy, impact classification, PII redaction |
| **Log Collector (Fluentbit)** | Ships logs from pod stdout to Kafka with durability guarantees | DaemonSet, 100MB disk buffer, position tracking across restarts, PII filter |
| **Kafka Transport** | Decouples producers/consumers, buffers during outages | 3 topics (failures, audit, all), 7-day retention, multiple consumer groups |
| **Failure Aggregator** | Groups events by stack hash, computes blast radius, fires alerts | 5-min tumbling window, causal suppression rules, threshold-based alert routing |
| **Alert Router** | Gets the right alert to the right person at the right severity | P0-P2 routing matrix, dedup window, cascade suppression, PagerDuty/Slack/OpsGenie |
| **Tenant Notification** | Exposes tenant-safe failure information | Separate error code namespace, remediation hints, no internal details |
| **DLQ Watcher** | Monitors all DLQs as first-class failure signals | 60s poll, per-queue thresholds, document status auto-update |
| **Persistence** | Hot (90d PG+ES), Cold (1yr S3+Athena), Stack traces (S3 content-addressed) | Monthly partition rotation, ILM, Parquet export |

**Guarantees:**
- Every failure produces a structured event (enforced by SDK + CI lint).
- Events survive pod crashes (container log files + Fluentbit position tracking).
- Events survive Kafka outages (Fluentbit disk buffer + container log files).
- Alerts are deduplicated and causally suppressed (1 root cause = 1 alert).
- Tenants see only what they should see (separate error code namespace, no infra details).
- Logging never blocks the data pipeline (fire-and-forget from application).
- Cost: ~$910/month incremental (logging infrastructure is amortized across the platform).

---

## Appendix F: Database Architecture — Extracted Information & User Log Storage

This appendix defines the complete database architecture for persisting extracted document information and user activity logs. It consolidates all relational schema design, partitioning strategies, indexing, security controls, and scaling considerations into a single reference.

### F.1 Design Principles

| Principle | Implementation |
|---|---|
| **Tenant isolation** | `tenant_id` on every table; PostgreSQL Row-Level Security (RLS) policies enforce isolation at the database engine level |
| **Schema flexibility** | Tenant-defined extraction schemas use EAV (entity-attribute-value) with typed columns — no DDL per tenant |
| **Write scalability** | Time-based partitioning on high-volume tables; hash partitioning on `tenant_id` for extracted fields |
| **Read scalability** | Read replicas for query traffic; materialized views for dashboards; Elasticsearch for full-text search |
| **Auditability** | Append-only audit log with immutable partitions; every data mutation recorded |
| **Data integrity** | Foreign keys, CHECK constraints, transactional outbox for cross-store consistency |
| **Encryption** | AES-256 at rest (RDS encryption), TLS 1.3 in transit, optional per-tenant KMS keys for field-level encryption |
| **Cost efficiency** | Partition pruning reduces scan volume; cold partitions archived to S3; partial indexes minimize storage overhead |

### F.2 Physical Topology

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Database Physical Architecture                         │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │  PostgreSQL Cluster (RDS Multi-AZ)                                  │ │
│  │                                                                     │ │
│  │  ┌─────────────┐   ┌──────────────────────────────────────────────┐│ │
│  │  │  Primary     │   │  Read Replicas (3, one per AZ)              ││ │
│  │  │  (r6g.4xlarge│   │  ┌──────────┐ ┌──────────┐ ┌──────────┐   ││ │
│  │  │   16vCPU     │   │  │ Rep AZ-a │ │ Rep AZ-b │ │ Rep AZ-c │   ││ │
│  │  │   128GB RAM) │   │  │ r6g.2xl  │ │ r6g.2xl  │ │ r6g.2xl  │   ││ │
│  │  │              │   │  └──────────┘ └──────────┘ └──────────┘   ││ │
│  │  │  Handles:    │   │                                            ││ │
│  │  │  - All writes│   │  Handle:                                   ││ │
│  │  │  - Strong    │   │  - All read queries (~80% of traffic)      ││ │
│  │  │    consistency│  │  - Dashboard aggregations                  ││ │
│  │  │    reads     │   │  - Search/filter queries                   ││ │
│  │  └─────────────┘   └──────────────────────────────────────────────┘│ │
│  │                                                                     │ │
│  │  Connection Pooling: PgBouncer sidecar per application pod          │ │
│  │  (transaction mode, 200 conn/pool, ~2000 app conns → ~800 DB conns)│ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                                                                          │
│  ┌──────────────────────┐  ┌──────────────────────────────────────────┐ │
│  │  Redis Cluster        │  │  Elasticsearch Cluster                   │ │
│  │  (ElastiCache, 3-node)│  │  (3 data nodes, per-tenant indices)     │ │
│  │                       │  │                                          │ │
│  │  - Session cache      │  │  - Full-text search on extracted data   │ │
│  │  - Rate limit counters│  │  - Document search by field values      │ │
│  │  - Processing status  │  │  - Aggregation dashboards               │ │
│  │  - Tenant concurrency │  │  - Time-bucketed indices with ILM       │ │
│  │    tracking           │  │                                          │ │
│  └──────────────────────┘  └──────────────────────────────────────────┘ │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  S3 (Object Storage)                                             │    │
│  │  - Full extraction JSON blobs (complete result per document)     │    │
│  │  - ML artifacts (source data for lazy re-extraction)             │    │
│  │  - Archived audit log partitions (Parquet, >90 days)             │    │
│  │  - Stack traces (content-addressed by hash)                      │    │
│  │  Lifecycle: Standard → IA (30d) → Glacier (90d)                  │    │
│  └──────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────┘
```

### F.3 Schema Overview — Logical Database Map

```
┌──────────────────────────────────────────────────────────────────────────┐
│                     Logical Schema Map                                    │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │  CORE TABLES (Tenant & Identity)                                    │ │
│  │  ┌──────────────┐  ┌──────────────┐  ┌────────────────────┐        │ │
│  │  │  tenants      │  │  users        │  │  api_keys           │        │ │
│  │  │  (tenant      │  │  (user        │  │  (programmatic      │        │ │
│  │  │   profiles)   │◄─┤   accounts)   │  │   access creds)     │        │ │
│  │  └──────┬───────┘  └──────┬───────┘  └────────────────────┘        │ │
│  │         │                 │                                         │ │
│  └─────────┼─────────────────┼─────────────────────────────────────────┘ │
│            │                 │                                            │
│  ┌─────────┼─────────────────┼─────────────────────────────────────────┐ │
│  │  DOCUMENT TABLES          │                                          │ │
│  │  ┌──────▼───────┐  ┌─────▼────────┐  ┌────────────────────┐        │ │
│  │  │  documents    │  │  uploads      │  │  document_events    │        │ │
│  │  │  (metadata,   │  │  (multipart   │  │  (status state      │        │ │
│  │  │   status,     │  │   tracking)   │  │   machine log)      │        │ │
│  │  │   lifecycle)  │  └──────────────┘  └────────────────────┘        │ │
│  │  └──────┬───────┘                                                   │ │
│  │         │                                                           │ │
│  └─────────┼───────────────────────────────────────────────────────────┘ │
│            │                                                              │
│  ┌─────────┼───────────────────────────────────────────────────────────┐ │
│  │  EXTRACTION TABLES                                                   │ │
│  │  ┌──────▼───────┐  ┌───────────────┐  ┌────────────────────┐       │ │
│  │  │  extractions  │──►extracted_fields│  │extraction_schemas  │       │ │
│  │  │  (per-doc     │  │(EAV typed     │  │(tenant-defined     │       │ │
│  │  │   results)    │  │ field values) │  │ output schemas)    │       │ │
│  │  └──────┬───────┘  └───────────────┘  └────────────────────┘       │ │
│  │         │                                                           │ │
│  │  ┌──────▼────────────┐  ┌──────────────────────┐                   │ │
│  │  │  extraction_outbox │  │  review_queue          │                   │ │
│  │  │  (async fanout to  │  │  (human-in-the-loop    │                   │ │
│  │  │   S3/ES/Kafka)     │  │   correction items)    │                   │ │
│  │  └───────────────────┘  └──────────────────────┘                   │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │  WEBHOOK TABLES                                                      │ │
│  │  ┌──────────────────┐  ┌──────────────────────┐                     │ │
│  │  │  webhook_endpoints │  │  webhook_deliveries   │                     │ │
│  │  │  (tenant config)   │  │  (delivery log,       │                     │ │
│  │  │                    │  │   retry tracking)      │                     │ │
│  │  └──────────────────┘  └──────────────────────┘                     │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │  LOGGING & AUDIT TABLES                                              │ │
│  │  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │ │
│  │  │  audit_log         │  │  user_activity_log │  │  failure_events   │  │ │
│  │  │  (immutable,       │  │  (user actions,    │  │  (system errors,  │  │ │
│  │  │   security events) │  │   API calls, UI)   │  │   failure detail) │  │ │
│  │  └──────────────────┘  └──────────────────┘  └──────────────────┘  │ │
│  │  ┌──────────────────┐                                               │ │
│  │  │  failure_summaries │                                               │ │
│  │  │  (aggregated       │                                               │ │
│  │  │   dashboard data)  │                                               │ │
│  │  └──────────────────┘                                               │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────┘
```

### F.4 Core Tables — Tenants, Users & Identity

```sql
-- ============================================================
-- TENANT & IDENTITY SCHEMA
-- ============================================================

-- Tenants: root entity for multi-tenancy. Every row in the system
-- traces back to a tenant_id.
CREATE TABLE tenants (
    tenant_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name             VARCHAR(256) NOT NULL,
    slug             VARCHAR(64) NOT NULL UNIQUE,       -- URL-safe identifier
    plan_tier        VARCHAR(16) NOT NULL DEFAULT 'free',
                     -- CONSTRAINT: free / pro / enterprise
    status           VARCHAR(16) NOT NULL DEFAULT 'active',
                     -- active / suspended / offboarded

    -- Quotas (enforcement at API gateway + workers)
    max_uploads_per_day     INTEGER NOT NULL DEFAULT 10,
    max_document_size_bytes BIGINT NOT NULL DEFAULT 524288000,  -- 500MB
    max_concurrent_pipeline INTEGER NOT NULL DEFAULT 2,
    max_webhooks            INTEGER NOT NULL DEFAULT 5,
    rate_limit_rpm          INTEGER NOT NULL DEFAULT 100,

    -- Encryption
    kms_key_arn      VARCHAR(256),                -- per-tenant KMS key (enterprise)
    encryption_mode  VARCHAR(16) NOT NULL DEFAULT 'platform',
                     -- platform (shared key) / tenant (dedicated CMK)

    -- Metadata
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT valid_plan CHECK (plan_tier IN ('free', 'pro', 'enterprise')),
    CONSTRAINT valid_status CHECK (status IN ('active', 'suspended', 'offboarded')),
    CONSTRAINT valid_encryption CHECK (encryption_mode IN ('platform', 'tenant'))
);
CREATE INDEX idx_tenants_status ON tenants (status) WHERE status != 'active';

-- Users: individual accounts within a tenant
CREATE TABLE users (
    user_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(tenant_id),
    email            VARCHAR(320) NOT NULL,
    email_verified   BOOLEAN NOT NULL DEFAULT false,
    password_hash    VARCHAR(256),                 -- bcrypt/argon2id
    display_name     VARCHAR(128),
    role             VARCHAR(16) NOT NULL DEFAULT 'viewer',
                     -- admin / uploader / viewer
    status           VARCHAR(16) NOT NULL DEFAULT 'active',
                     -- active / disabled / pending_invite

    mfa_enabled      BOOLEAN NOT NULL DEFAULT false,
    mfa_secret_enc   BYTEA,                       -- encrypted TOTP secret

    last_login_at    TIMESTAMPTZ,
    last_login_ip    INET,
    failed_login_count INTEGER NOT NULL DEFAULT 0,
    locked_until     TIMESTAMPTZ,                  -- account lockout after failures

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (tenant_id, email),
    CONSTRAINT valid_role CHECK (role IN ('admin', 'uploader', 'viewer')),
    CONSTRAINT valid_user_status CHECK (status IN ('active', 'disabled', 'pending_invite'))
);
CREATE INDEX idx_users_tenant ON users (tenant_id);
CREATE INDEX idx_users_email ON users (email);

-- API keys: programmatic access credentials (service accounts, SDK access)
CREATE TABLE api_keys (
    key_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(tenant_id),
    created_by       UUID NOT NULL REFERENCES users(user_id),
    key_prefix       CHAR(8) NOT NULL,            -- first 8 chars (for identification)
    key_hash         VARCHAR(128) NOT NULL,        -- SHA-256 hash of full key
    name             VARCHAR(128) NOT NULL,        -- human label ("Production key")
    scopes           TEXT[] NOT NULL DEFAULT '{}',  -- ["upload", "read", "webhook"]
    status           VARCHAR(16) NOT NULL DEFAULT 'active',
                     -- active / revoked / expired
    expires_at       TIMESTAMPTZ,
    last_used_at     TIMESTAMPTZ,
    last_used_ip     INET,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at       TIMESTAMPTZ,

    CONSTRAINT valid_key_status CHECK (status IN ('active', 'revoked', 'expired'))
);
CREATE INDEX idx_api_keys_prefix ON api_keys (key_prefix) WHERE status = 'active';
CREATE INDEX idx_api_keys_tenant ON api_keys (tenant_id);

-- Refresh tokens: JWT refresh token tracking (single-use, rotated)
CREATE TABLE refresh_tokens (
    token_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id          UUID NOT NULL REFERENCES users(user_id),
    tenant_id        UUID NOT NULL,
    token_hash       VARCHAR(128) NOT NULL UNIQUE, -- SHA-256 hash
    device_info      JSONB,                        -- user agent, IP, device fingerprint
    is_revoked       BOOLEAN NOT NULL DEFAULT false,
    expires_at       TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    rotated_at       TIMESTAMPTZ                   -- set when replaced by new token
);
CREATE INDEX idx_refresh_tokens_user ON refresh_tokens (user_id)
    WHERE is_revoked = false;
CREATE INDEX idx_refresh_tokens_expiry ON refresh_tokens (expires_at)
    WHERE is_revoked = false;
```

### F.5 Document Tables — Uploads, Metadata & State Machine

```sql
-- ============================================================
-- DOCUMENT LIFECYCLE SCHEMA
-- ============================================================

-- Documents: core metadata record for each uploaded file
CREATE TABLE documents (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(tenant_id),
    uploaded_by      UUID REFERENCES users(user_id),

    -- File metadata
    filename         VARCHAR(512) NOT NULL,
    content_type     VARCHAR(128) NOT NULL,
    file_size_bytes  BIGINT NOT NULL,
    sha256_hash      CHAR(64) NOT NULL,           -- hex-encoded SHA-256
    page_count       INTEGER,                      -- set after validation stage

    -- Storage references
    s3_bucket        VARCHAR(128) NOT NULL,
    s3_key           VARCHAR(512) NOT NULL,
    storage_class    VARCHAR(32) NOT NULL DEFAULT 'STANDARD',

    -- Pipeline status (state machine)
    status           VARCHAR(24) NOT NULL DEFAULT 'pending',
                     -- pending / uploading / validating / validated
                     -- / ml_processing / ml_completed / extracting
                     -- / completed / failed / cancelled
    status_detail    TEXT,                         -- human-readable detail on failure

    -- Classification (set by ML pipeline)
    document_type    VARCHAR(64),                  -- invoice, receipt, contract, etc.
    classification_confidence NUMERIC(4,3),

    -- Lifecycle
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,
    archived_at      TIMESTAMPTZ,
    deleted_at       TIMESTAMPTZ,                  -- soft delete for retention compliance

    CONSTRAINT valid_doc_status CHECK (status IN (
        'pending', 'uploading', 'validating', 'validated',
        'ml_processing', 'ml_completed', 'extracting',
        'completed', 'failed', 'cancelled'
    ))
);

-- Primary lookup: tenant's documents with status filtering
CREATE INDEX idx_documents_tenant_status ON documents (tenant_id, status, created_at DESC);
-- Deduplication: find existing document by hash within tenant
CREATE INDEX idx_documents_tenant_hash ON documents (tenant_id, sha256_hash);
-- Soft delete filter: exclude deleted from default queries
CREATE INDEX idx_documents_active ON documents (tenant_id, created_at DESC)
    WHERE deleted_at IS NULL;
-- Archive candidate lookup
CREATE INDEX idx_documents_archive ON documents (storage_class, updated_at)
    WHERE archived_at IS NULL AND status = 'completed';

-- Uploads: multipart upload tracking (presigned URL state)
CREATE TABLE uploads (
    upload_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id      UUID NOT NULL REFERENCES documents(id),
    tenant_id        UUID NOT NULL,
    s3_upload_id     VARCHAR(256) NOT NULL,        -- S3 multipart upload ID

    total_parts      INTEGER NOT NULL,
    part_size_bytes  BIGINT NOT NULL,
    completed_parts  INTEGER NOT NULL DEFAULT 0,
    status           VARCHAR(16) NOT NULL DEFAULT 'in_progress',
                     -- in_progress / completed / aborted / expired

    presigned_url_expiry TIMESTAMPTZ NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,

    CONSTRAINT valid_upload_status CHECK (status IN (
        'in_progress', 'completed', 'aborted', 'expired'
    ))
);
CREATE INDEX idx_uploads_document ON uploads (document_id);
-- Cleanup: find expired uploads for S3 lifecycle abort
CREATE INDEX idx_uploads_expired ON uploads (presigned_url_expiry)
    WHERE status = 'in_progress';

-- Document events: immutable log of every status transition
-- Enables full audit trail of processing pipeline per document
CREATE TABLE document_events (
    event_id         BIGSERIAL,
    document_id      UUID NOT NULL,
    tenant_id        UUID NOT NULL,
    from_status      VARCHAR(24),
    to_status        VARCHAR(24) NOT NULL,
    triggered_by     VARCHAR(64) NOT NULL,         -- service name or user_id
    event_metadata   JSONB,                        -- stage-specific detail
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (created_at, event_id)             -- partition key first
) PARTITION BY RANGE (created_at);

-- Monthly partitions managed by pg_partman
-- Retention: 6 months hot, then archived to S3 as Parquet
CREATE INDEX idx_doc_events_document ON document_events (document_id, created_at DESC);
CREATE INDEX idx_doc_events_tenant ON document_events (tenant_id, created_at DESC);
```

### F.6 Extracted Information Tables

This is the core data store for processed document results. The design uses an EAV (entity-attribute-value) model with typed columns to support arbitrary tenant-defined schemas without requiring DDL changes per tenant.

```sql
-- ============================================================
-- EXTRACTION SCHEMA
-- ============================================================

-- Extraction schemas: tenant-defined output structure definitions
CREATE TABLE extraction_schemas (
    schema_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(tenant_id),
    name             VARCHAR(128) NOT NULL,        -- "invoice_v3", "receipt_us"
    version          INTEGER NOT NULL DEFAULT 1,
    status           VARCHAR(16) NOT NULL DEFAULT 'active',
                     -- active / deprecated / draft

    -- Schema definition
    applies_when     JSONB NOT NULL,               -- classification match rules
    output_schema    JSONB NOT NULL,               -- JSON Schema defining expected output
    binding_rules    JSONB NOT NULL,               -- field binding DSL definitions
    validation_rules JSONB,                        -- business rule expressions
    normalizer_config JSONB,                       -- per-field normalization config

    -- Confidence thresholds
    default_min_confidence NUMERIC(4,3) NOT NULL DEFAULT 0.800,
    review_threshold       NUMERIC(4,3) NOT NULL DEFAULT 0.700,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    deprecated_at    TIMESTAMPTZ,

    UNIQUE (tenant_id, name, version),
    CONSTRAINT valid_schema_status CHECK (status IN ('active', 'deprecated', 'draft'))
);
CREATE INDEX idx_schemas_tenant_active ON extraction_schemas (tenant_id)
    WHERE status = 'active';

-- Extractions: one record per document per extraction run
CREATE TABLE extractions (
    extraction_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id      UUID NOT NULL REFERENCES documents(id),
    tenant_id        UUID NOT NULL,
    schema_id        UUID NOT NULL REFERENCES extraction_schemas(schema_id),
    version          INTEGER NOT NULL DEFAULT 1,   -- increments on re-extraction

    status           VARCHAR(24) NOT NULL,
                     -- completed / review_required / validation_failed / in_progress
    overall_confidence NUMERIC(4,3),               -- 0.000–1.000

    -- Storage references
    full_result_s3_key     VARCHAR(512),            -- complete JSON result in S3
    ml_artifacts_s3_prefix VARCHAR(512),            -- source ML outputs (for re-extraction)

    -- Metrics
    field_count      INTEGER,                      -- total fields extracted
    fields_below_threshold INTEGER,                -- count below confidence threshold
    processing_duration_ms INTEGER,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,

    UNIQUE (document_id, version)
);
CREATE INDEX idx_extractions_tenant_doc ON extractions (tenant_id, document_id);
CREATE INDEX idx_extractions_review ON extractions (tenant_id, status)
    WHERE status = 'review_required';
CREATE INDEX idx_extractions_recent ON extractions (tenant_id, created_at DESC);

-- Extracted fields: EAV model with typed value columns
-- Partitioned by hash on tenant_id for write distribution at scale
CREATE TABLE extracted_fields (
    extraction_id    UUID NOT NULL REFERENCES extractions(extraction_id),
    field_path       VARCHAR(256) NOT NULL,        -- "vendor.name", "line_items[0].amount"
    field_type       VARCHAR(16) NOT NULL,         -- string / number / date / money / bool / json

    -- Typed value columns — exactly one non-null per row
    value_text       TEXT,
    value_number     NUMERIC(20,6),
    value_date       DATE,
    value_timestamp  TIMESTAMPTZ,
    value_bool       BOOLEAN,
    value_json       JSONB,                        -- nested objects / arrays

    -- Money stored as integer minor units (cents) to avoid float errors
    value_money_minor    BIGINT,
    value_money_currency CHAR(3),                  -- ISO 4217

    -- Provenance
    confidence       NUMERIC(4,3),                 -- 0.000–1.000
    source_page      INTEGER,
    source_bbox      NUMERIC(6,4)[4],              -- [x0,y0,x1,y1] normalized coords
    normalization_warnings TEXT[],

    PRIMARY KEY (extraction_id, field_path)
);

-- Query pattern: "find documents where vendor.name = 'ACME Corp'"
CREATE INDEX idx_fields_path_text ON extracted_fields (field_path, value_text)
    INCLUDE (extraction_id);
CREATE INDEX idx_fields_path_date ON extracted_fields (field_path, value_date)
    WHERE value_date IS NOT NULL;
CREATE INDEX idx_fields_path_money ON extracted_fields (field_path, value_money_minor)
    WHERE value_money_minor IS NOT NULL;
CREATE INDEX idx_fields_path_number ON extracted_fields (field_path, value_number)
    WHERE value_number IS NOT NULL;
CREATE INDEX idx_fields_extraction ON extracted_fields (extraction_id);

-- Extraction outbox: transactional outbox for async fan-out to S3, ES, Kafka
CREATE TABLE extraction_outbox (
    outbox_id        CHAR(26) PRIMARY KEY,         -- ULID (time-sortable)
    extraction_id    UUID NOT NULL,
    payload_json     JSONB NOT NULL,
    targets          VARCHAR(16)[] NOT NULL,        -- ['s3','elasticsearch','kafka']
    targets_complete VARCHAR(16)[] NOT NULL DEFAULT '{}',
    status           VARCHAR(12) NOT NULL DEFAULT 'pending',
    attempts         INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,

    CONSTRAINT valid_outbox_status CHECK (status IN ('pending', 'done', 'failed'))
) PARTITION BY RANGE (created_at);
-- Daily partitions. Completed partitions dropped after 7 days.
CREATE INDEX idx_outbox_pending ON extraction_outbox (outbox_id)
    WHERE status = 'pending';

-- Human review queue: items flagged for manual review
CREATE TABLE review_queue (
    review_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    extraction_id    UUID NOT NULL REFERENCES extractions(extraction_id),
    tenant_id        UUID NOT NULL,
    document_id      UUID NOT NULL,

    -- Review context
    flagged_fields   JSONB NOT NULL,               -- [{field_path, confidence, reason}]
    priority         SMALLINT NOT NULL DEFAULT 0,   -- higher = more urgent
    status           VARCHAR(16) NOT NULL DEFAULT 'pending',
                     -- pending / in_review / approved / corrected / rejected

    -- Assignment
    assigned_to      UUID REFERENCES users(user_id),
    assigned_at      TIMESTAMPTZ,

    -- Resolution
    corrections      JSONB,                        -- reviewer's corrections
    resolved_by      UUID REFERENCES users(user_id),
    resolved_at      TIMESTAMPTZ,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT valid_review_status CHECK (status IN (
        'pending', 'in_review', 'approved', 'corrected', 'rejected'
    ))
);
CREATE INDEX idx_review_tenant_pending ON review_queue (tenant_id, priority DESC)
    WHERE status IN ('pending', 'in_review');
CREATE INDEX idx_review_assigned ON review_queue (assigned_to)
    WHERE status = 'in_review';
```

**Why EAV with typed columns:** Tenants define arbitrary extraction schemas with fields named by their business domain (`vendor.name`, `po_number`, `customs_value`). A fixed-column model would require DDL migrations on every schema change. A pure JSONB column cannot efficiently support range queries on dates or monetary amounts. The typed-column EAV model provides both schema flexibility and query performance through targeted partial indexes on each value type.

### F.7 Webhook Configuration & Delivery Log Tables

```sql
-- ============================================================
-- WEBHOOK SCHEMA
-- ============================================================

-- Webhook endpoints: tenant-configured notification targets
CREATE TABLE webhook_endpoints (
    endpoint_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(tenant_id),
    url              VARCHAR(2048) NOT NULL,
    description      VARCHAR(256),

    -- Security
    signing_secret_enc BYTEA NOT NULL,             -- encrypted HMAC signing secret
    signing_algorithm  VARCHAR(16) NOT NULL DEFAULT 'hmac-sha256',

    -- Configuration
    events           TEXT[] NOT NULL,               -- ["document.completed", "document.failed"]
    is_active        BOOLEAN NOT NULL DEFAULT true,
    timeout_ms       INTEGER NOT NULL DEFAULT 30000,
    max_retries      INTEGER NOT NULL DEFAULT 6,

    -- Health tracking
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    is_disabled_auto     BOOLEAN NOT NULL DEFAULT false, -- auto-disabled after N failures
    last_success_at      TIMESTAMPTZ,
    last_failure_at      TIMESTAMPTZ,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_webhooks_tenant_active ON webhook_endpoints (tenant_id)
    WHERE is_active = true AND is_disabled_auto = false;

-- Webhook deliveries: every delivery attempt is logged
CREATE TABLE webhook_deliveries (
    delivery_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    endpoint_id      UUID NOT NULL REFERENCES webhook_endpoints(endpoint_id),
    tenant_id        UUID NOT NULL,
    document_id      UUID,

    event_type       VARCHAR(64) NOT NULL,
    idempotency_key  UUID NOT NULL,
    payload_hash     CHAR(64) NOT NULL,            -- SHA-256 of payload

    -- Delivery status
    status           VARCHAR(16) NOT NULL DEFAULT 'pending',
                     -- pending / delivered / failed / dlq
    attempt_count    INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL,

    -- Response tracking
    last_http_status INTEGER,
    last_response_ms INTEGER,
    last_error       TEXT,
    next_retry_at    TIMESTAMPTZ,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at     TIMESTAMPTZ,
    failed_at        TIMESTAMPTZ,

    CONSTRAINT valid_delivery_status CHECK (status IN (
        'pending', 'delivered', 'failed', 'dlq'
    ))
) PARTITION BY RANGE (created_at);
-- Monthly partitions. Retention: 90 days hot, then S3 archive.
CREATE INDEX idx_deliveries_retry ON webhook_deliveries (next_retry_at)
    WHERE status = 'pending' AND next_retry_at IS NOT NULL;
CREATE INDEX idx_deliveries_tenant ON webhook_deliveries (tenant_id, created_at DESC);
CREATE INDEX idx_deliveries_endpoint ON webhook_deliveries (endpoint_id, created_at DESC);
```

### F.8 User Activity Log & Audit Trail Tables

Two separate log tables serve different purposes: the **audit log** captures security-relevant events for compliance (SOC 2, GDPR), while the **user activity log** captures operational user behavior for analytics, billing, and troubleshooting.

```sql
-- ============================================================
-- AUDIT & USER ACTIVITY LOG SCHEMA
-- ============================================================

-- Audit log: immutable, append-only security event record
-- Every security-relevant action across the platform.
-- Retained 7 years minimum (SOC 2 compliance).
CREATE TABLE audit_log (
    event_id         CHAR(26) NOT NULL,            -- ULID (time-sortable, globally unique)
    timestamp        TIMESTAMPTZ NOT NULL,

    -- Actor
    actor_type       VARCHAR(16) NOT NULL,          -- user / api_key / system / service
    actor_id         VARCHAR(64) NOT NULL,           -- user_id, key_id, or service name
    tenant_id        UUID,
    ip_address       INET,
    user_agent       VARCHAR(512),

    -- Action
    action           VARCHAR(64) NOT NULL,           -- e.g., "document.upload.initiated"
    action_category  VARCHAR(24) NOT NULL,           -- auth / data_access / config_change
                                                     --  / admin / export / deletion
    resource_type    VARCHAR(32),                    -- document / user / webhook / schema
    resource_id      VARCHAR(128),

    -- Outcome
    result           VARCHAR(8) NOT NULL,            -- success / failure / denied
    failure_reason   TEXT,

    -- Context (non-PII metadata)
    context          JSONB,                         -- endpoint, parameters, change diff

    PRIMARY KEY (timestamp, event_id)
) PARTITION BY RANGE (timestamp);

-- Monthly partitions managed by pg_partman
-- Partitions < 90 days: SSD storage, queryable
-- Partitions 90d–7y: exported to S3 as Parquet, dropped from PG
-- S3 archive: queryable via Athena for compliance investigations

CREATE INDEX idx_audit_tenant ON audit_log (tenant_id, timestamp DESC)
    WHERE tenant_id IS NOT NULL;
CREATE INDEX idx_audit_actor ON audit_log (actor_id, timestamp DESC);
CREATE INDEX idx_audit_action ON audit_log (action, timestamp DESC);
CREATE INDEX idx_audit_resource ON audit_log (resource_type, resource_id, timestamp DESC)
    WHERE resource_id IS NOT NULL;

-- User activity log: operational user behavior tracking
-- Used for: billing (API call counts), analytics, usage dashboards,
--           rate limit enforcement verification, abuse detection.
CREATE TABLE user_activity_log (
    activity_id      BIGSERIAL,
    timestamp        TIMESTAMPTZ NOT NULL,
    tenant_id        UUID NOT NULL,
    user_id          UUID,                         -- null for api_key-authenticated requests
    api_key_id       UUID,                         -- null for user-authenticated requests

    -- Request context
    method           VARCHAR(8) NOT NULL,           -- GET / POST / PUT / DELETE
    endpoint         VARCHAR(256) NOT NULL,         -- /v1/documents, /v1/uploads
    api_version      VARCHAR(4) NOT NULL,           -- v1, v2
    status_code      SMALLINT NOT NULL,
    response_time_ms INTEGER NOT NULL,
    request_size_bytes INTEGER,
    response_size_bytes INTEGER,

    -- Classification
    action_type      VARCHAR(32) NOT NULL,          -- upload / query / export / config
    billable         BOOLEAN NOT NULL DEFAULT false, -- counts toward usage quota
    rate_limited     BOOLEAN NOT NULL DEFAULT false, -- was this request throttled

    -- Client info
    ip_address       INET,
    country_code     CHAR(2),
    sdk_version      VARCHAR(32),                  -- client SDK identifier

    PRIMARY KEY (timestamp, activity_id)
) PARTITION BY RANGE (timestamp);

-- Daily partitions for user_activity_log (high volume)
-- Retention: 30 days hot in PG, then S3 Parquet archive for 1 year
-- Aggregated summaries materialized for billing dashboards

CREATE INDEX idx_activity_tenant_time ON user_activity_log (tenant_id, timestamp DESC);
CREATE INDEX idx_activity_user ON user_activity_log (user_id, timestamp DESC)
    WHERE user_id IS NOT NULL;
CREATE INDEX idx_activity_billable ON user_activity_log (tenant_id, timestamp)
    WHERE billable = true;
CREATE INDEX idx_activity_rate_limited ON user_activity_log (tenant_id, timestamp)
    WHERE rate_limited = true;

-- Usage summaries: pre-aggregated daily/monthly rollups for billing and dashboards
-- Materialized by a scheduled job from user_activity_log
CREATE TABLE usage_summaries (
    summary_id       BIGSERIAL PRIMARY KEY,
    tenant_id        UUID NOT NULL,
    period_type      VARCHAR(8) NOT NULL,           -- daily / monthly
    period_start     DATE NOT NULL,

    -- Counts
    total_api_calls        INTEGER NOT NULL DEFAULT 0,
    total_uploads          INTEGER NOT NULL DEFAULT 0,
    total_documents_processed INTEGER NOT NULL DEFAULT 0,
    total_extractions      INTEGER NOT NULL DEFAULT 0,
    total_webhook_deliveries INTEGER NOT NULL DEFAULT 0,

    -- Volume
    total_upload_bytes     BIGINT NOT NULL DEFAULT 0,
    total_storage_bytes    BIGINT NOT NULL DEFAULT 0,  -- snapshot at period end

    -- Rate limit events
    total_rate_limited     INTEGER NOT NULL DEFAULT 0,

    -- Processing metrics
    avg_processing_time_ms INTEGER,
    p95_processing_time_ms INTEGER,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (tenant_id, period_type, period_start)
);
CREATE INDEX idx_usage_tenant_period ON usage_summaries (tenant_id, period_type, period_start DESC);
```

### F.9 Failure Event Tables

Documented in detail in Appendix E.8. The key tables are:

| Table | Purpose | Partitioning | Retention |
|---|---|---|---|
| `failure_events` | Every system failure event with severity, trace correlation, blast radius | `PARTITION BY RANGE (timestamp)` — monthly | 90 days hot (PG), then S3 Parquet |
| `failure_summaries` | Aggregated dashboard summaries with alert tracking | None (moderate volume) | 90 days |

These tables live in the same PostgreSQL cluster but logically belong to the observability domain. The schema is defined in Appendix E.8.1.

### F.10 Partitioning Strategy

Partitioning is critical for managing table growth at 170 docs/sec peak throughput. Without it, tables with billions of rows degrade query performance and make maintenance operations (VACUUM, backups) prohibitively expensive.

```
┌────────────────────────────────────────────────────────────────────────┐
│                    Partitioning Strategy                                 │
│                                                                        │
│  Table                  │ Partition Key    │ Granularity │ Retention    │
│  ───────────────────────┼──────────────────┼─────────────┼──────────── │
│  document_events        │ created_at       │ Monthly     │ 6 months    │
│  extraction_outbox      │ created_at       │ Daily       │ 7 days      │
│  webhook_deliveries     │ created_at       │ Monthly     │ 90 days     │
│  audit_log              │ timestamp        │ Monthly     │ 90d PG +    │
│                         │                  │             │ 7yr S3      │
│  user_activity_log      │ timestamp        │ Daily       │ 30d PG +    │
│                         │                  │             │ 1yr S3      │
│  failure_events         │ timestamp        │ Monthly     │ 90 days     │
│                                                                        │
│  Non-partitioned (moderate volume):                                    │
│  documents, extractions, extracted_fields, tenants, users,             │
│  extraction_schemas, webhook_endpoints, review_queue                   │
│                                                                        │
│  Future sharding trigger (>500K tenants):                              │
│  extracted_fields → hash-partition by tenant_id (via Citus)            │
│  extractions → hash-partition by tenant_id                             │
│  documents → hash-partition by tenant_id                               │
│                                                                        │
│  Partition Management: pg_partman                                      │
│  - Auto-creates future partitions (3 months ahead)                     │
│  - Auto-detaches expired partitions                                    │
│  - Background worker runs every hour                                   │
│                                                                        │
│  Archival Pipeline:                                                    │
│  1. Partition reaches retention age                                    │
│  2. pg_dump partition → Parquet conversion                             │
│  3. Upload to S3 (logs-archive/{table}/{year}/{month}/)               │
│  4. Verify S3 upload (checksum match)                                  │
│  5. DROP partition from PostgreSQL                                      │
│  6. Cold data queryable via Athena (on-demand, pay-per-query)          │
└────────────────────────────────────────────────────────────────────────┘
```

**Why time-based partitioning over tenant-based:** At the current scale (100K users, not 500K+ tenants), time-based partitioning provides the best balance. Every query on log/event tables includes a time range, so partition pruning is highly effective. Tenant-based partitioning would create thousands of small partitions (one per tenant), increasing planning overhead. When write throughput to core data tables exceeds single-primary capacity (estimated at >500K tenants), Citus hash-partitioning by `tenant_id` adds horizontal write scaling.

### F.11 Indexing Strategy

```
┌──────────────────────────────────────────────────────────────────────────┐
│                       Indexing Philosophy                                  │
│                                                                          │
│  1. Every query must hit an index. Sequential scans are banned in        │
│     production (pg_hint_plan + query review in CI).                      │
│                                                                          │
│  2. Partial indexes where possible (WHERE clause reduces index size).    │
│     Example: idx_review_tenant_pending only indexes pending reviews,     │
│     not the 95% that are resolved.                                       │
│                                                                          │
│  3. Covering indexes (INCLUDE clause) for frequent read patterns to      │
│     enable index-only scans and avoid heap fetches.                      │
│                                                                          │
│  4. No over-indexing. Each index costs write performance + storage.      │
│     Indexes are justified by specific query patterns documented below.   │
│                                                                          │
│  5. CREATE INDEX CONCURRENTLY for all production index additions         │
│     (non-blocking, no table lock).                                       │
└──────────────────────────────────────────────────────────────────────────┘
```

**Key query patterns and their indexes:**

| Query Pattern | Table | Index Used | Notes |
|---|---|---|---|
| List tenant's documents by status | `documents` | `idx_documents_tenant_status` | Most common API query |
| Deduplicate upload by file hash | `documents` | `idx_documents_tenant_hash` | Called on every upload initiation |
| Find documents where field = value | `extracted_fields` | `idx_fields_path_text`, `_date`, `_money`, `_number` | Cross-document search |
| Get extraction for a document | `extractions` | `idx_extractions_tenant_doc` | Document detail page |
| List pending reviews | `review_queue` | `idx_review_tenant_pending` | Review dashboard |
| Retry pending webhooks | `webhook_deliveries` | `idx_deliveries_retry` | Webhook dispatcher polling |
| Audit trail for a resource | `audit_log` | `idx_audit_resource` | Compliance investigation |
| Tenant billing aggregation | `user_activity_log` | `idx_activity_billable` | Monthly billing job |
| Failed login detection | `users` | `idx_users_email` + `failed_login_count` | Brute-force protection |

### F.12 Row-Level Security (RLS) — Multi-Tenant Isolation

RLS is the last line of defense against cross-tenant data access. Even if application code has a bug that omits a `WHERE tenant_id = ...` clause, the database itself enforces isolation.

```sql
-- ============================================================
-- ROW-LEVEL SECURITY POLICIES
-- ============================================================

-- Enable RLS on all tenant-scoped tables
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE extractions ENABLE ROW LEVEL SECURITY;
ALTER TABLE extracted_fields ENABLE ROW LEVEL SECURITY;
ALTER TABLE extraction_schemas ENABLE ROW LEVEL SECURITY;
ALTER TABLE uploads ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_endpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE review_queue ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_activity_log ENABLE ROW LEVEL SECURITY;

-- Application sets tenant context on every connection:
--   SET app.current_tenant_id = '<tenant_uuid>';
-- PgBouncer sidecar injects this via connection init query.

-- Policy: users can only see their own tenant's data
CREATE POLICY tenant_isolation ON documents
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON extractions
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON extraction_schemas
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON uploads
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON webhook_endpoints
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON webhook_deliveries
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON review_queue
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON audit_log
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
CREATE POLICY tenant_isolation ON user_activity_log
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);

-- extracted_fields doesn't have tenant_id directly;
-- isolation enforced via JOIN to extractions (which has tenant_id).
-- For direct queries, a view with RLS-enforced join is used:
CREATE VIEW tenant_extracted_fields AS
    SELECT ef.*
    FROM extracted_fields ef
    JOIN extractions e ON ef.extraction_id = e.extraction_id
    WHERE e.tenant_id = current_setting('app.current_tenant_id')::UUID;

-- Superuser / migration roles bypass RLS (BYPASSRLS attribute)
-- Application roles do NOT have BYPASSRLS
-- Internal service roles (pipeline workers) have BYPASSRLS for
-- cross-tenant operations (e.g., processing orchestrator)
```

**RLS performance impact:** PostgreSQL appends the RLS predicate to every query as an additional WHERE clause. Because `tenant_id` is the leading column in all major indexes, the filter is applied during index scan — not as a post-filter. Measured overhead: <1ms per query.

### F.13 Encryption & Data Protection

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Database Encryption Architecture                       │
│                                                                          │
│  Layer 1: Encryption at Rest                                             │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  RDS Storage Encryption (AES-256)                                  │  │
│  │  - Enabled by default on all instances                             │  │
│  │  - AWS-managed KMS key (default) or customer-managed CMK           │  │
│  │  - Covers: data files, WAL logs, automated backups, snapshots      │  │
│  │  - Read replicas inherit encryption from primary                   │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Layer 2: Encryption in Transit                                          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  TLS 1.3 enforced on all database connections                      │  │
│  │  - rds.force_ssl = 1 (PostgreSQL parameter)                        │  │
│  │  - Application connection strings: sslmode=verify-full             │  │
│  │  - Certificate pinning via rds-combined-ca-bundle                  │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Layer 3: Application-Level Field Encryption (Enterprise Tier)           │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  For enterprise tenants requiring field-level encryption:           │  │
│  │                                                                    │  │
│  │  - Per-tenant KMS key (tenants.kms_key_arn)                        │  │
│  │  - Sensitive fields encrypted before DB write:                     │  │
│  │    • api_keys.key_hash → additional envelope encryption            │  │
│  │    • webhook_endpoints.signing_secret_enc → KMS envelope           │  │
│  │    • users.mfa_secret_enc → KMS envelope                          │  │
│  │    • extracted_fields.value_text (when schema marks field          │  │
│  │      as "sensitive": true) → KMS envelope                         │  │
│  │                                                                    │  │
│  │  Envelope Encryption Pattern:                                      │  │
│  │  1. Generate data encryption key (DEK) via KMS GenerateDataKey     │  │
│  │  2. Encrypt field value with DEK (AES-256-GCM)                     │  │
│  │  3. Store encrypted DEK + ciphertext in DB column                  │  │
│  │  4. On read: KMS Decrypt(encrypted DEK) → DEK → decrypt value     │  │
│  │                                                                    │  │
│  │  GDPR Crypto-Shredding:                                            │  │
│  │  - Delete tenant's KMS key → all encrypted data irrecoverable      │  │
│  │  - No need to locate/delete individual records                     │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Layer 4: Backup Encryption                                              │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  - Automated RDS backups: encrypted with same KMS key as instance  │  │
│  │  - Manual snapshots: encrypted                                     │  │
│  │  - Cross-region DR replica: encrypted with DR region's KMS key     │  │
│  │  - S3 Parquet archives: SSE-KMS encryption                         │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

### F.14 Connection Management & Pooling

```
┌────────────────────────────────────────────────────────────────────────┐
│                  Connection Management Architecture                     │
│                                                                        │
│  Application Pod                                                       │
│  ┌──────────────────────────────────────────────────────────┐          │
│  │  App Container ──► PgBouncer Sidecar ──► PostgreSQL      │          │
│  │  (10 logical     (transaction mode,   (actual DB         │          │
│  │   connections)    200 pool max)        connection)        │          │
│  └──────────────────────────────────────────────────────────┘          │
│                                                                        │
│  PgBouncer Configuration:                                              │
│  ┌─────────────────────────────────────────────────────────┐           │
│  │  pool_mode = transaction                                │           │
│  │  max_client_conn = 200                                  │           │
│  │  default_pool_size = 10      (per-database)             │           │
│  │  reserve_pool_size = 5       (overflow buffer)          │           │
│  │  reserve_pool_timeout = 3s                              │           │
│  │  server_lifetime = 3600      (recycle connections/hr)   │           │
│  │  server_idle_timeout = 600   (close idle DB conns)      │           │
│  │  query_timeout = 30s         (kill long queries)        │           │
│  │  client_tls_sslmode = require                           │           │
│  │  server_tls_sslmode = verify-full                       │           │
│  │                                                         │           │
│  │  Tenant context injection (connect_query):              │           │
│  │  SET app.current_tenant_id = '%u';                      │           │
│  │  (mapped from authenticated user's tenant claim)        │           │
│  └─────────────────────────────────────────────────────────┘           │
│                                                                        │
│  Connection Math (at 100K concurrent users):                           │
│  - 200 API pods × 10 app connections = 2,000 PgBouncer sessions       │
│  - PgBouncer multiplexes to ~200 real connections to Primary           │
│  - PgBouncer multiplexes to ~200 real connections per Read Replica     │
│  - Total real DB connections: ~800 (Primary 200 + Replicas 3×200)     │
│  - PostgreSQL max_connections: 500 per instance (with headroom)        │
│                                                                        │
│  Read/Write Split (ORM-level routing):                                 │
│  - Writes (INSERT/UPDATE/DELETE): Primary only (~20% of queries)       │
│  - Reads (SELECT): Round-robin across replicas (~80% of queries)       │
│  - Strong-consistency reads (e.g., "did my upload start?"):            │
│    routed to Primary                                                   │
│  - Replica lag monitoring: if lag > 1s, reads fail over to Primary     │
└────────────────────────────────────────────────────────────────────────┘
```

### F.15 Data Lifecycle & Retention

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Data Lifecycle Management                               │
│                                                                          │
│  ┌─────────────────────┬──────────────┬───────────────┬───────────────┐  │
│  │ Data Category        │ Hot (PG/SSD) │ Warm (S3-IA)  │ Cold/Archive  │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Documents metadata   │ Indefinite   │ —             │ Soft-deleted  │  │
│  │                      │ (active)     │               │ after offboard│  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Extracted fields     │ Indefinite   │ —             │ Deleted on    │  │
│  │ & extractions        │ (active)     │               │ tenant offboard│ │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Document events      │ 6 months     │ —             │ S3 Parquet    │  │
│  │                      │              │               │ (1 year)      │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Extraction outbox    │ 7 days       │ —             │ Dropped       │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Webhook deliveries   │ 90 days      │ —             │ S3 Parquet    │  │
│  │                      │              │               │ (1 year)      │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Audit log            │ 90 days      │ S3 Parquet    │ S3 Glacier    │  │
│  │                      │              │ (90d–1yr)     │ (1yr–7yr)     │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ User activity log    │ 30 days      │ S3 Parquet    │ —             │  │
│  │                      │              │ (30d–1yr)     │               │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Usage summaries      │ Indefinite   │ —             │ —             │  │
│  │ (aggregated)         │              │               │               │  │
│  ├─────────────────────┼──────────────┼───────────────┼───────────────┤  │
│  │ Failure events       │ 90 days      │ S3 Parquet    │ —             │  │
│  │                      │              │ (90d–1yr)     │               │  │
│  └─────────────────────┴──────────────┴───────────────┴───────────────┘  │
│                                                                          │
│  Tenant Offboarding (GDPR Right to Erasure):                             │
│  1. Mark tenant status = 'offboarded'                                    │
│  2. Crypto-shred: delete tenant's KMS key (if per-tenant encryption)     │
│  3. Queue bulk delete job:                                               │
│     - DELETE FROM extracted_fields via extraction_id join                 │
│     - DELETE FROM extractions WHERE tenant_id = ?                        │
│     - DELETE FROM documents WHERE tenant_id = ?                          │
│     - DELETE FROM all tenant-scoped tables                               │
│     - S3: delete all objects under tenant prefix                         │
│  4. Batch delete in 10K-row chunks (avoid long locks)                    │
│  5. VACUUM affected tables after completion                              │
│  6. Write audit record: "tenant.data.purged" (retained in audit log)     │
│                                                                          │
│  Automated by: scheduled pg_cron jobs + application-level lifecycle svc  │
└──────────────────────────────────────────────────────────────────────────┘
```

### F.16 Scaling Roadmap

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Database Scaling Roadmap                                │
│                                                                          │
│  Phase 1: Current Architecture (≤100K concurrent users, ≤50K tenants)    │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  - Single primary (r6g.4xlarge, 16 vCPU, 128GB)                   │  │
│  │  - 3 read replicas (one per AZ)                                   │  │
│  │  - PgBouncer sidecar pooling                                      │  │
│  │  - Time-based partitioning on log/event tables                    │  │
│  │  - Redis caching for hot data (processing status, sessions)       │  │
│  │  - Elasticsearch for full-text search                             │  │
│  │  - Estimated write load: ~500 TPS, read load: ~5,000 QPS          │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Phase 2: Vertical Scale-Up (100K–300K users, 50K–200K tenants)         │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Trigger: Write latency p99 > 50ms sustained                      │  │
│  │  - Upgrade primary to r6g.8xlarge (32 vCPU, 256GB)                │  │
│  │  - Add 2 more read replicas (total 5)                             │  │
│  │  - Introduce hash partitioning on extracted_fields by tenant_id   │  │
│  │  - Add connection pooling tiers (separate pools for API vs workers)│  │
│  │  - Estimated write load: ~1,500 TPS, read load: ~15,000 QPS       │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Phase 3: Horizontal Sharding (>300K users, >500K tenants)              │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Trigger: Write latency p99 > 100ms sustained after Phase 2       │  │
│  │  - Deploy Citus extension for PostgreSQL                          │  │
│  │  - Shard key: tenant_id (hash-based distribution)                 │  │
│  │  - Distributed tables: documents, extractions, extracted_fields   │  │
│  │  - Reference tables: tenants, extraction_schemas (replicated)     │  │
│  │  - Local tables: audit_log, user_activity_log (already partitioned)│  │
│  │  - Tenant-aware query routing (collocated joins within tenant)    │  │
│  │  - Estimated capacity: millions of tenants, ~10,000 TPS writes    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Invariants Across All Phases:                                           │
│  - RLS policies always active (tenant isolation guaranteed)              │
│  - PgBouncer sidecar pattern unchanged                                   │
│  - Read/write split routing unchanged                                    │
│  - Partitioning strategy on time-series tables unchanged                 │
│  - Elasticsearch handles full-text search (not PostgreSQL)               │
│  - S3 handles blob storage (never stored in PostgreSQL)                  │
└──────────────────────────────────────────────────────────────────────────┘
```

### F.17 Backup & Recovery

| Strategy | Configuration | RPO | RTO |
|---|---|---|---|
| **Automated RDS backups** | Daily snapshot, 35-day retention | < 24h (worst case) | ~30 min (restore from snapshot) |
| **Continuous WAL archiving** | RDS Point-in-Time Recovery (PITR) | < 5 min | ~30 min |
| **Cross-region replica** | Async replication to DR region (us-west-2) | < 1 hour | < 4 hours (promote replica) |
| **S3 Parquet archives** | Archived partitions stored in S3 with versioning | N/A (historical data) | Minutes (Athena query) |
| **Logical backup** | Weekly pg_dump of schema + reference tables | Weekly | ~1 hour |

**Recovery testing:** Quarterly restore drills from both PITR and cross-region replica promotion. Restore target: complete database operational within RTO, data consistent to within RPO.

### F.18 Monitoring & Alerting

| Metric | Source | Alert Threshold | Action |
|---|---|---|---|
| **Replication lag** | `pg_stat_replication` | > 1s sustained 5 min | Redirect reads to primary; investigate |
| **Connection pool utilization** | PgBouncer stats | > 80% pool capacity | Scale API pods or increase pool size |
| **Active connections** | `pg_stat_activity` | > 400 (of 500 max) | Alert P1; investigate connection leak |
| **Long-running queries** | `pg_stat_activity` | > 30s duration | Auto-kill via PgBouncer `query_timeout`; alert |
| **Table bloat** | `pg_stat_user_tables` (dead tuples) | > 20% dead tuple ratio | Trigger manual VACUUM; review autovacuum config |
| **Partition count** | `pg_partman` metrics | Missing future partition | Alert; verify pg_partman worker health |
| **Disk usage** | RDS CloudWatch | > 75% allocated storage | Enable RDS auto-scaling or manual resize |
| **Write latency p99** | Application metrics | > 50ms (Phase 1 trigger) | Begin Phase 2 scaling evaluation |
| **Query cache hit ratio** | `pg_stat_database` | < 95% | Review shared_buffers, work_mem tuning |
| **Index usage** | `pg_stat_user_indexes` | Unused index for > 30 days | Evaluate for removal (reduce write overhead) |

### F.19 Key Design Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| **EAV with typed columns** for extracted fields | Supports arbitrary tenant schemas without DDL per tenant. Typed columns enable efficient range queries on dates/numbers. | More complex queries than a flat table. Mitigated by materialized views and Elasticsearch for complex aggregations. |
| **Separate audit_log and user_activity_log** | Different retention (7yr vs 1yr), different access patterns (compliance vs analytics), different write volumes. | Two tables to maintain instead of one. Justified by the 7x retention difference and query isolation. |
| **Time-based partitioning** (not tenant-based) | Most queries include time range. Partition pruning is highly effective. Avoids thousands of tiny partitions. | Cross-tenant queries on recent data scan all tenant rows within time range. Acceptable because RLS filters efficiently via indexed tenant_id. |
| **PgBouncer sidecar** (not centralized) | No SPOF in connection pooling. Per-pod locality eliminates network hop. | More memory overhead per pod (~50MB each). Justified by eliminating a critical SPOF. |
| **Deferred sharding** (Citus only at Phase 3) | Sharding adds complexity. Single-primary + read replicas handles 100K concurrent users. Premature sharding wastes engineering effort. | Must execute a migration to Citus when threshold is hit. Mitigated by designing tenant_id as shard key from day one (all tables have it). |
| **S3 for full extraction results** (not PostgreSQL) | Complete JSON results can be large (10KB–1MB per document). Storing in PG bloats tables and backups. S3 is cheaper and handles large objects natively. | Extra S3 GET for full result retrieval. Mitigated by Redis caching of frequently accessed results. |
| **Append-only audit log with S3 archival** | Immutability guarantees for compliance. PG partitions keep hot data fast. S3+Athena handles historical queries at low cost. | Cold queries (>90 days) are slower (Athena, seconds). Acceptable for compliance investigations which are infrequent. |
| **Usage summaries as materialized rollups** | Raw activity log is too large for real-time billing queries. Pre-aggregated daily/monthly summaries serve dashboards and billing instantly. | Summaries are eventually consistent (computed by scheduled job). Acceptable for billing which runs on daily/monthly cycles. |

### F.20 Summary

| Domain | Tables | Storage Engine | Key Characteristics |
|---|---|---|---|
| **Tenant & Identity** | `tenants`, `users`, `api_keys`, `refresh_tokens` | PostgreSQL | RLS-enforced, indexed by email/tenant, token rotation support |
| **Document Lifecycle** | `documents`, `uploads`, `document_events` | PostgreSQL (events partitioned monthly) | State machine tracking, SHA-256 dedup, soft-delete for compliance |
| **Extracted Information** | `extractions`, `extracted_fields`, `extraction_schemas`, `extraction_outbox`, `review_queue` | PostgreSQL + S3 (full JSON) + Elasticsearch (search) | EAV typed columns, transactional outbox for cross-store consistency, human review workflow |
| **Webhooks** | `webhook_endpoints`, `webhook_deliveries` | PostgreSQL (deliveries partitioned monthly) | HMAC signing, exponential retry tracking, auto-disable on failure |
| **Audit & User Logs** | `audit_log`, `user_activity_log`, `usage_summaries` | PostgreSQL (partitioned daily/monthly) → S3 Parquet → Athena | Append-only audit (7yr), activity log (1yr), pre-aggregated billing summaries |
| **Failure Tracking** | `failure_events`, `failure_summaries` | PostgreSQL (partitioned monthly) | Correlation by trace_id, stack hash grouping, tenant-safe error mapping |

**Storage distribution at steady state (estimated):**

```
PostgreSQL (hot):   ~2 TB  (documents, extractions, fields, active partitions)
S3 (warm/cold):     ~50 TB (raw docs, extraction JSON, archived log partitions)
Elasticsearch:      ~500 GB (extraction search indices, time-bucketed)
Redis:              ~20 GB  (sessions, rate limits, status cache, concurrency counters)
```

**Guarantees:**
- Every record traces to a `tenant_id` — no orphaned cross-tenant data.
- RLS policies enforce isolation at the database engine level, independent of application code.
- All data encrypted at rest (AES-256) and in transit (TLS 1.3).
- Audit log is immutable and retained for 7 years (SOC 2 / GDPR compliance).
- Partitioning + archival keeps PostgreSQL lean — only hot data in the database.
- Scaling path is defined from day one (vertical → read replicas → Citus sharding) with clear triggers at each phase.

---

## Appendix G: 99.9% System Availability — Problem Statement & Solution Architecture

### G.1 Problem Statement

#### G.1.1 What 99.9% Availability Actually Means

99.9% availability is not a vague aspiration. It is a hard mathematical constraint on how much the system is permitted to be unavailable.

```
┌──────────────────────────────────────────────────────────────────────┐
│               99.9% Availability — The Math                           │
│                                                                      │
│  Availability = (uptime / total_time) × 100                         │
│                                                                      │
│  Allowed downtime budget per period:                                 │
│  ┌──────────────┬─────────────────────────────────────────────────┐  │
│  │  Period       │  Max allowed downtime (0.1% of period)         │  │
│  ├──────────────┼─────────────────────────────────────────────────┤  │
│  │  Per day      │  1 minute 26 seconds                           │  │
│  │  Per week     │  10 minutes 4 seconds                          │  │
│  │  Per month    │  43 minutes 49 seconds                         │  │
│  │  Per year     │  8 hours 45 minutes 36 seconds                 │  │
│  └──────────────┴─────────────────────────────────────────────────┘  │
│                                                                      │
│  A SINGLE unplanned incident that takes 44 minutes to resolve        │
│  exhausts the ENTIRE monthly error budget.                           │
│                                                                      │
│  A single deployment that causes a 10-minute outage consumes         │
│  23% of the monthly budget — in one release.                         │
└──────────────────────────────────────────────────────────────────────┘
```

This constraint means that failures are not just a reliability concern — they are a contractual obligation. Every architectural decision must be evaluated against its contribution to uptime.

#### G.1.2 The Core Problem: Every Component is a Failure Point

A SaaS platform of this complexity consists of dozens of interdependent components. The availability of the end-to-end system is the **product** of every component's individual availability. This is the fundamental challenge.

```
┌──────────────────────────────────────────────────────────────────────┐
│              System Availability = Product of Component Availabilities│
│                                                                      │
│  If a request flows through N sequential components:                 │
│                                                                      │
│  System Availability = A₁ × A₂ × A₃ × ... × Aₙ                    │
│                                                                      │
│  Example — 8-component request path:                                 │
│  CDN (99.99%) × WAF (99.99%) × LB (99.99%) × API (99.9%)           │
│  × Queue (99.99%) × Worker (99.9%) × DB (99.95%) × S3 (99.99%)     │
│                                                                      │
│  = 0.9999 × 0.9999 × 0.9999 × 0.999 × 0.9999 × 0.999              │
│    × 0.9995 × 0.9999                                                │
│  ≈ 99.74%                                                           │
│                                                                      │
│  99.74% availability = 23+ hours of downtime per year               │
│  TARGET is 99.9% = 8.76 hours per year                              │
│                                                                      │
│  Conclusion: A naïve single-instance architecture CANNOT meet        │
│  the 99.9% target. Redundancy at every layer is mandatory.          │
└──────────────────────────────────────────────────────────────────────┘
```

#### G.1.3 Failure Root Cause Taxonomy

Every availability incident originates from one of six root cause categories. Each requires a different class of solution.

```
┌──────────────────────────────────────────────────────────────────────┐
│                  Failure Root Cause Taxonomy                          │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 1: Infrastructure Failure                             │ │
│  │  What: Physical or virtual hardware fails (AZ outage, node      │ │
│  │  crash, disk failure, network partition, hypervisor fault)      │ │
│  │  Frequency: Low but guaranteed to occur at cloud scale          │ │
│  │  Impact: High — complete loss of affected component             │ │
│  │  Example: AWS AZ-1a network partition (45 min, all pods in AZ   │ │
│  │  become unreachable)                                            │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 2: Deployment-Induced Failure                         │ │
│  │  What: A software release introduces a regression, memory leak, │ │
│  │  config error, or DB migration that breaks production            │ │
│  │  Frequency: High — every deployment carries risk                 │ │
│  │  Impact: Variable — can range from partial degradation to full  │ │
│  │  outage                                                         │ │
│  │  Example: A new API version returns 500 for 15% of requests due │ │
│  │  to an unhandled null pointer introduced in the release          │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 3: Dependency Failure                                 │ │
│  │  What: A downstream service the platform depends on degrades or  │ │
│  │  becomes unavailable (DB, cache, queue, external API)           │ │
│  │  Frequency: Medium — cloud services have their own failure modes │ │
│  │  Impact: Cascading — one dependency failure can take down        │ │
│  │  multiple platform components if not isolated                   │ │
│  │  Example: Redis cluster experiences split-brain; rate limit      │ │
│  │  counters become inconsistent, causing cascading 429s            │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 4: Traffic Overload                                   │ │
│  │  What: Request volume exceeds system capacity, causing latency   │ │
│  │  spikes, timeout cascades, and eventual crash loops              │ │
│  │  Frequency: Medium — viral events, marketing spikes, scrapers    │ │
│  │  Impact: Can degrade the system for ALL users including those    │ │
│  │  sending normal traffic                                          │ │
│  │  Example: A single enterprise tenant uploads 50K documents in    │ │
│  │  90 minutes, saturating all worker pods                          │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 5: Data Corruption / State Inconsistency              │ │
│  │  What: Bad data in the database or message queue causes          │ │
│  │  repeated worker crashes (poison messages), incorrect responses, │ │
│  │  or silent data loss                                             │ │
│  │  Frequency: Low but extremely high impact per occurrence         │ │
│  │  Example: A malformed document triggers an unhandled parser      │ │
│  │  exception, crashing every worker that picks it up               │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │  Category 6: Human / Operational Error                          │ │
│  │  What: Accidental config change, runbook mistake, accidental     │ │
│  │  data deletion, wrong environment targeted by a script           │ │
│  │  Frequency: Medium — humans make mistakes under pressure         │ │
│  │  Impact: Often the most severe — hard to detect, hard to reverse │ │
│  │  Example: Engineer runs a DB migration on production instead of  │ │
│  │  staging, locking a table for 12 minutes                         │ │
│  └─────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────┘
```

#### G.1.4 Why This Platform is Especially Challenging

The specific characteristics of this platform make 99.9% harder to achieve than for a typical CRUD API:

| Challenge | Why it Matters |
|---|---|
| **2 GB file uploads** | Long-lived connections (up to 24h for slow clients) are far more likely to be interrupted by rolling restarts and infrastructure events |
| **Multi-stage async pipeline** | A failure at any of 3 pipeline stages must not lose the document — queues, checkpoints, and DLQs must absorb failures invisibly |
| **100K concurrent users** | At this concurrency, any single point of failure instantly affects thousands of users simultaneously |
| **GPU workloads** | GPU nodes have longer cold-start times (45–90s), meaning capacity cannot appear instantly after a node failure |
| **Webhook delivery contracts** | A platform outage that drops webhook events breaks customer integrations — the impact extends beyond the outage window |
| **Multi-tenant shared infrastructure** | A single misbehaving tenant can trigger a noisy-neighbor failure that degrades all other tenants |
| **Database as a shared bottleneck** | Every service reads/writes to the same PostgreSQL cluster — a slow migration or runaway query degrades all services simultaneously |

---

### G.2 Solution Architecture Overview

The solution is organized into **five defense layers**. Each layer addresses a specific category of failure from G.1.3. Together they compose the full 99.9% availability strategy.

```
┌──────────────────────────────────────────────────────────────────────────┐
│              Five-Layer Availability Defense Architecture                  │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Layer 1: Eliminate Single Points of Failure (Infrastructure)    │    │
│  │  Addresses: Category 1 (Infrastructure Failure)                  │    │
│  │  Mechanism: Redundancy at every layer — multi-AZ, replicas,      │    │
│  │  clustered caches, replicated queues, warm standby DR            │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                            │                                             │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Layer 2: Isolate and Contain Failures (Bulkheads & Degradation) │    │
│  │  Addresses: Categories 3 & 4 (Dependency Failure, Overload)      │    │
│  │  Mechanism: Circuit breakers, bulkheads, graceful degradation,   │    │
│  │  rate limiting, back-pressure, queue-based decoupling            │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                            │                                             │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Layer 3: Safe Deployments (Zero-Downtime Releases)              │    │
│  │  Addresses: Category 2 (Deployment-Induced Failure)              │    │
│  │  Mechanism: Canary releases, automated rollback, feature flags,  │    │
│  │  online DB migrations, blue/green for DB schema changes          │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                            │                                             │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Layer 4: Detect and Recover Fast (Observability & Automation)   │    │
│  │  Addresses: All categories (detection speed determines impact)   │    │
│  │  Mechanism: SLO-aligned alerting, burn rate tracking, automated  │    │
│  │  remediation runbooks, chaos engineering                         │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                            │                                             │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Layer 5: Prevent Human Error (Operational Safety)               │    │
│  │  Addresses: Category 6 (Human / Operational Error)               │    │
│  │  Mechanism: Change controls, dry-run gates, blast-radius limits,  │    │
│  │  immutable infrastructure, peer review requirements              │    │
│  └──────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.3 Layer 1 — Eliminate Single Points of Failure

**Problem addressed:** Any single component that, if it fails, takes the entire service down. This is the most direct cause of outages and the first thing that must be solved.

#### G.3.1 Multi-AZ Redundancy Model

Every tier of the stack runs across all three availability zones simultaneously. The failure of any single AZ causes a capacity reduction, not an outage.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Multi-AZ Redundancy Layout                             │
│                              Region: us-east-1                           │
│                                                                          │
│   AZ-1a (33% traffic)    AZ-1b (33% traffic)    AZ-1c (33% traffic)     │
│  ┌────────────────┐      ┌────────────────┐      ┌────────────────┐      │
│  │ API Pods       │      │ API Pods       │      │ API Pods       │      │
│  │ (min 3/AZ)    │      │ (min 3/AZ)    │      │ (min 3/AZ)    │      │
│  ├────────────────┤      ├────────────────┤      ├────────────────┤      │
│  │ Validation     │      │ Validation     │      │ Validation     │      │
│  │ Workers        │      │ Workers        │      │ Workers        │      │
│  ├────────────────┤      ├────────────────┤      ├────────────────┤      │
│  │ ML Workers     │      │ ML Workers     │      │ ML Workers     │      │
│  │ (GPU)          │      │ (GPU)          │      │ (GPU)          │      │
│  ├────────────────┤      ├────────────────┤      ├────────────────┤      │
│  │ Extraction     │      │ Extraction     │      │ Extraction     │      │
│  │ Workers        │      │ Workers        │      │ Workers        │      │
│  ├────────────────┤      ├────────────────┤      ├────────────────┤      │
│  │ PostgreSQL     │      │ PostgreSQL     │      │ PostgreSQL     │      │
│  │ PRIMARY        │      │ Read Replica   │      │ Read Replica   │      │
│  ├────────────────┤      ├────────────────┤      ├────────────────┤      │
│  │ Redis Node     │      │ Redis Node     │      │ Redis Node     │      │
│  │ (Primary shard)│      │ (Replica shard)│      │ (Replica shard)│      │
│  └────────────────┘      └────────────────┘      └────────────────┘      │
│                                                                          │
│  AZ failure scenario (AZ-1a fails):                                      │
│  - Traffic rerouted to AZ-1b + AZ-1c (50/50) by ALB health check       │
│  - Capacity drops from 100% to 67% — system remains functional          │
│  - K8s HPA detects load increase, schedules new pods in healthy AZs     │
│  - PostgreSQL: if primary (AZ-1a) fails → Multi-AZ RDS auto-promotes    │
│    standby (AZ-1b) to primary within 60 seconds                         │
│  - Redis: cluster topology auto-promotes replicas in healthy AZs        │
│  - SQS/Kafka: inherently multi-AZ, no manual intervention needed        │
│                                                                          │
│  Net impact: <60 second degradation during DB failover, then full       │
│  operation at reduced capacity until new pods are scheduled.             │
│  This consumes approximately 1 minute of monthly error budget.           │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.3.2 Component-Level Redundancy Requirements

| Component | Redundancy Model | Minimum Instances | Failover Mechanism | Failover Time |
|---|---|---|---|---|
| API Gateway | Active-active, all AZs | 3 per AZ (9 total) | ALB health checks | < 5s (DNS TTL + health check) |
| Application API pods | Active-active, all AZs | 3 per AZ (9 total) | K8s liveness probe → pod replacement | < 30s |
| PostgreSQL | Active-passive (Multi-AZ RDS) | 1 primary + 3 replicas | RDS automatic failover | < 60s |
| Redis | Active-active cluster (3-node) | 1 per AZ (3 total) | Cluster auto-promotion | < 15s |
| SQS / Kafka | Managed multi-AZ (provider SLA) | N/A (managed) | Transparent | < 1s |
| S3 | 11-nines durability, 99.99% avail | N/A (managed) | Transparent | < 1s |
| Validation Workers | Active-active, all AZs | 2 per AZ (6 total) | Queue re-delivery (visibility timeout) | 0s (queue redelivers) |
| ML GPU Workers | Active-active, all AZs | 1 per AZ (3 total) | Queue re-delivery + KEDA scale-up | < 90s (model load) |
| Extraction Workers | Active-active, all AZs | 2 per AZ (6 total) | Queue re-delivery | 0s (queue redelivers) |
| Webhook Dispatcher | Active-active, all AZs | 1 per AZ (3 total) | Queue re-delivery | 0s (queue redelivers) |
| Load Balancer | Multi-AZ ALB | Managed (AWS) | Transparent | < 1s |

#### G.3.3 Database High Availability: The Critical Path

The database is the most availability-sensitive component because it is the only stateful component that cannot simply be re-run from a queue. A database outage is an immediate API outage.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                   PostgreSQL HA Architecture                               │
│                                                                          │
│  Normal Operation:                                                       │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │                                                                  │    │
│  │  App pods ──► PgBouncer ──► Router ──┬──► Primary (AZ-1a) WRITES│    │
│  │  (writes)                            │                           │    │
│  │                                      └──► Read Replica × 3 READS│    │
│  │  App pods ──► PgBouncer ──► Router ──►    (round-robin, AZ-1b/c)│    │
│  │  (reads)                                                         │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Primary Failure (AZ-1a network partition):                              │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  T+0s:   Primary becomes unreachable                             │    │
│  │  T+10s:  RDS detects failure via health checks                   │    │
│  │  T+10s:  Writes begin failing (5xx from API until failover)      │    │
│  │  T+60s:  RDS promotes AZ-1b replica to new primary               │    │
│  │  T+60s:  DNS endpoint updated (rds.endpoint → new primary IP)    │    │
│  │  T+65s:  PgBouncer reconnects to new primary                     │    │
│  │  T+65s:  Write operations resume normally                        │    │
│  │                                                                  │    │
│  │  Downtime window: ~55 seconds                                    │    │
│  │  Error budget consumed: 55s / 2,629,800s/month = 0.002%          │    │
│  │  (leaves 97.8% of monthly budget intact after one DB failover)   │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Mitigation for the 55-second gap:                                       │
│  - API layer: writes that fail during failover are retried with          │
│    exponential backoff (max 3 retries over 90s)                          │
│  - Read traffic: immediately redirected to remaining healthy replicas     │
│  - Connection pool: PgBouncer queues connections during reconnect        │
│    (server_login_retry = 1s, max 30 retries)                             │
│  - Client-facing: 503 responses with Retry-After: 5 header              │
│    (clients retry, requests are not permanently lost)                    │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.3.4 Warm Standby DR Region

The Multi-AZ deployment protects against individual component failures and single-AZ outages. The warm standby DR region protects against full regional failures (rare but possible: regional network issues, power events, software incidents affecting an entire AWS region).

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Warm Standby DR Architecture                           │
│                                                                          │
│   Primary Region (us-east-1)         DR Region (us-west-2)              │
│  ┌──────────────────────────┐        ┌──────────────────────────┐        │
│  │  Full-capacity K8s       │  Async  │  Scaled-down K8s        │        │
│  │  (100% traffic)          │──────► │  (20% baseline capacity, │        │
│  │                          │        │   auto-scales to 100%)   │        │
│  │  PostgreSQL Primary       │  WAL   │  PostgreSQL              │        │
│  │  (r6g.4xlarge)           │──────► │  Read Replica            │        │
│  │                          │        │  (promotable)            │        │
│  │  S3 Bucket (primary)     │ CRR   │  S3 Bucket (replica)    │        │
│  │                          │──────► │                          │        │
│  │  Route 53 (ACTIVE)       │        │  Route 53 (STANDBY)     │        │
│  │  Health check: 30s       │        │  DNS failover target     │        │
│  └──────────────────────────┘        └──────────────────────────┘        │
│                                                                          │
│  Failover Trigger:                                                       │
│  - Route 53 health check fails for primary region (3 consecutive        │
│    30s checks = 90s to trigger)                                          │
│                                                                          │
│  Automated Failover Sequence:                                            │
│  T+0s:    Primary region health checks fail                              │
│  T+90s:   Route 53 DNS TTL expires, traffic routes to DR region         │
│  T+90s:   DR K8s cluster receives traffic, scales out via HPA/KEDA     │
│  T+95s:   DR PostgreSQL replica promoted to standalone primary           │
│  T+180s:  DR region at 50% of full capacity                             │
│  T+300s:  DR region at full capacity (all HPA targets satisfied)        │
│                                                                          │
│  Total failover time: ~5 minutes                                         │
│  This consumes 5/43.8 = 11.4% of monthly error budget                  │
│  (one full regional failover per month still meets 99.9% target)        │
│                                                                          │
│  Data Loss (RPO):                                                        │
│  - PostgreSQL async replication lag: typically <1s, worst case <60s     │
│  - S3 Cross-Region Replication: eventually consistent, <15 min          │
│  - In-flight SQS messages: not replicated — recovered via S3 event      │
│    replay (S3 events re-trigger processing on DR queue)                  │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.4 Layer 2 — Isolate and Contain Failures

**Problem addressed:** Even with redundancy, failures in one component can cascade and degrade healthy components. This layer ensures failures stay contained.

#### G.4.1 Circuit Breaker Pattern — Per Dependency

A circuit breaker prevents a slow or failing dependency from accumulating blocked threads and connections, which would eventually exhaust resources and crash the caller.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Circuit Breaker State Machine                           │
│                                                                          │
│       CLOSED (normal)                                                    │
│       │ All requests pass through                                        │
│       │ Failure counter increments on error                              │
│       │                                                                  │
│       ├─── failure_rate > threshold ──────────────────────►  OPEN       │
│       │    (within sliding window)                          │ All requests│
│       │                                                     │ rejected   │
│       │                                                     │ immediately │
│       │                                                     │ (fast fail)│
│       │◄── 2/3 probes succeed ─────────────────────────────┤            │
│       │                                              timeout│            │
│       │                                        HALF-OPEN ◄──┘            │
│       │                                        Allow N probe requests    │
│       │                                        Measure success rate      │
│                                                                          │
│  Per-Component Configuration:                                            │
│  ┌──────────────────┬──────────┬────────────┬──────────┬──────────────┐  │
│  │ Component        │Threshold │Window      │Timeout   │ Fallback     │  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ PostgreSQL Read  │ 30% fail │ 20 requests│ 10s      │ Redis cache  │  │
│  │ Replica          │          │            │          │ (stale OK)   │  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ Redis Cache      │ 30% fail │ 20 requests│ 5s       │ DB direct    │  │
│  │                  │          │            │          │ query        │  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ Elasticsearch    │ 50% fail │ 10 requests│ 30s      │ Skip index   │  │
│  │ Indexing         │          │            │          │ (backfill Q) │  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ ML Inference     │ 50% fail │ 10 requests│ 30s      │ Previous     │  │
│  │                  │          │            │          │ model version│  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ Webhook Delivery │ 70% fail │ 20 per URL │ 60s      │ Retry queue  │  │
│  │ (per endpoint)   │          │            │          │ (24h window) │  │
│  ├──────────────────┼──────────┼────────────┼──────────┼──────────────┤  │
│  │ External Virus   │ 50% fail │ 10 requests│ 60s      │ Quarantine   │  │
│  │ Scan (ClamAV)    │          │            │          │ + manual     │  │
│  └──────────────────┴──────────┴────────────┴──────────┴──────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

**Critical principle:** Every circuit breaker has a defined **fallback**. An open circuit does not mean a failed request — it means a degraded response. The API remains up; some features degrade gracefully.

#### G.4.2 Bulkhead Pattern — Prevent Cross-Service Contamination

Bulkheads give each downstream dependency its own isolated resource pool (thread pool, connection pool, queue). One slow dependency cannot exhaust resources needed by other dependencies.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Bulkhead Resource Isolation                            │
│                                                                          │
│  WITHOUT Bulkheads (danger):                                             │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Shared thread pool (100 threads)                                  │  │
│  │                                                                    │  │
│  │  DB calls: 90 threads blocked (slow DB)                           │  │
│  │  Redis calls: 5 threads waiting                                    │  │
│  │  S3 calls: 5 threads waiting                                       │  │
│  │  → All 100 threads exhausted → ALL requests fail (not just DB)    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  WITH Bulkheads (safe):                                                  │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Per-dependency thread pools:                                      │  │
│  │                                                                    │  │
│  │  DB pool:    30 threads → DB slow → only DB calls degrade         │  │
│  │  Redis pool: 20 threads → unaffected by DB issues                 │  │
│  │  S3 pool:    20 threads → unaffected by DB issues                 │  │
│  │  HTTP pool:  30 threads → unaffected by DB issues                 │  │
│  │  → System continues serving reads from Redis, uploads to S3       │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Implementation: Resilience4j (Java) / tenacity (Python) / circuit       │
│  breaker middleware configured per-route in service mesh (Istio)         │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.4.3 Graceful Degradation — API Behavior Under Partial Failure

When dependencies fail, the API should remain available with reduced functionality rather than failing entirely. Each endpoint defines its degradation mode.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Graceful Degradation Matrix                            │
│                                                                          │
│  Failing Component    │ Affected Feature         │ Degraded Response     │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Redis (cache)        │ Status polling           │ Query DB directly     │
│                       │ Rate limit enforcement   │ Conservative limit    │
│                       │                          │ (fail-safe: allow)    │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Read Replica DB      │ Document list queries    │ Route to primary      │
│                       │ Extraction results       │ (reduces replica      │
│                       │                          │ capacity benefit)     │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Elasticsearch        │ Full-text search         │ Return empty results  │
│                       │                          │ with "search         │
│                       │                          │ temporarily degraded" │
│                       │                          │ flag in response      │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Extraction worker    │ Extraction results       │ Document stays in    │
│  pool saturated       │ delayed                  │ EXTRACTING status;   │
│                       │                          │ webhook delayed but  │
│                       │                          │ not dropped          │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  ML GPU workers       │ New document processing  │ Queue documents;     │
│  at capacity          │                          │ SLO latency warning  │
│                       │                          │ issued to tenant     │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Primary DB write     │ Document upload          │ 503 with             │
│  path (during         │ initiation               │ Retry-After: 5       │
│  failover, 60s)       │                          │ Client retries after │
│                       │                          │ failover completes   │
│  ─────────────────────┼──────────────────────────┼─────────────────────  │
│  Webhook delivery     │ User notification        │ Events queued in DB; │
│  endpoint unreachable │                          │ 24h retry window;   │
│                       │                          │ API status endpoint  │
│                       │                          │ always available     │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.4.4 Queue-Based Decoupling — Absorbing Spikes Without Dropping Work

The message queue between upload completion and the processing pipeline is not just an architectural convenience — it is the primary mechanism for absorbing load spikes without dropping work.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Queue as Availability Buffer                           │
│                                                                          │
│  Scenario: Burst of 5,000 documents uploaded in 2 minutes               │
│                                                                          │
│  WITHOUT queue (synchronous pipeline):                                   │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Upload API ──► Validation ──► ML ──► Extraction ──► Response      │  │
│  │                                                                    │  │
│  │  5,000 requests × 30s processing = 41 hours of work               │  │
│  │  → Workers saturate in seconds                                     │  │
│  │  → API returns 503 after queue full                                │  │
│  │  → Documents LOST (not retried by clients)                         │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  WITH queue (async pipeline):                                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Upload API ──► S3 ──► SQS Queue ──► Workers (scale up via KEDA)  │  │
│  │                          │                                         │  │
│  │  Upload API responds     │ Documents queue up (no data loss)       │  │
│  │  immediately: 200 OK     │ Workers scale from 20 → 100 pods       │  │
│  │  + document_id           │ Processing completes over next hour     │  │
│  │                          │ Webhook delivered when done             │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  The queue absorbs the burst. The API remains 100% available.            │
│  Processing latency increases temporarily, but availability is preserved.│
│                                                                          │
│  Queue overflow protection (extreme bursts):                             │
│  - SQS: max 120K in-flight messages before upload throttling (429)      │
│  - Throttled uploads: return 429 + Retry-After header                   │
│  - Client SDK: handles 429 with jitter-backoff automatically             │
│  - Existing in-flight uploads: never affected by throttling              │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.4.5 Rate Limiting and Tenant Isolation — Preventing Noisy Neighbors

One misbehaving tenant must never degrade availability for other tenants. Three enforcement tiers work together:

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Three-Tier Tenant Isolation                            │
│                                                                          │
│  Tier 1: API Rate Limiting (Admission Control)                           │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Per-tenant sliding window counter in Redis                        │  │
│  │  Exceeded → 429 response before request enters the system         │  │
│  │  Free: 100 req/min │ Pro: 1K req/min │ Enterprise: 10K req/min    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                            │                                             │
│  Tier 2: Weighted Fair Queue (Processing Pipeline)                       │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Three separate queues with weighted worker polling:               │  │
│  │  Enterprise (50%) │ Pro (35%) │ Free (15%)                        │  │
│  │  Guarantee: Free/Pro tenants always get their share even when      │  │
│  │  Enterprise submits maximum concurrency                            │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                            │                                             │
│  Tier 3: Per-Tenant Pipeline Concurrency Cap                             │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Max documents in pipeline simultaneously per tenant:              │  │
│  │  Free: 2 │ Pro: 20 │ Enterprise: 200                              │  │
│  │  Tracked in Redis: INCR on enter, DECR on exit                    │  │
│  │  Over limit → document queued at dispatch, not sent to worker     │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Combined effect: Even a Free tenant running malicious load tests        │
│  cannot degrade Enterprise tenant processing or saturate the API.        │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.5 Layer 3 — Safe Deployments (Zero-Downtime Releases)

**Problem addressed:** Every deployment is a potential outage. Deployments that cause regressions, bad config, or DB migrations that lock tables are one of the leading causes of real-world availability incidents.

#### G.5.1 Canary Release Strategy

No release goes directly to 100% of traffic. Every release follows a staged exposure pattern with automated health gates.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Canary Release Flow                                    │
│                                                                          │
│  Code merge → CI passes → Container built & signed → ArgoCD detects     │
│                                                                          │
│  Stage 1: 5% Canary                                                      │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  5% of traffic → new version pods                                  │  │
│  │  95% of traffic → stable version pods                              │  │
│  │                                                                    │  │
│  │  Health gates (automated, 5-minute window):                        │  │
│  │  ✓ Error rate (5xx) < 0.5%                                        │  │
│  │  ✓ p99 latency ≤ 1.2× baseline                                    │  │
│  │  ✓ No increase in DB error rate                                    │  │
│  │  ✓ No crash loops (pod restart count = 0)                          │  │
│  │                                                                    │  │
│  │  Pass → advance to Stage 2                                         │  │
│  │  Fail → automatic rollback (traffic → 0% new, 100% stable)        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                            │                                             │
│  Stage 2: 25% Canary (10-minute gate)                                    │
│  Stage 3: 50% Canary (10-minute gate)                                    │
│  Stage 4: 100% (promotion)                                               │
│                                                                          │
│  Maximum blast radius of a bad release:                                  │
│  - 5% canary stage: only 5% of users see the bad version                │
│  - 5-minute gate: worst case 5 min × 5% impact = 0.25% user-minutes    │
│  - Auto-rollback: returns to stable in <30 seconds                      │
│  - Error budget consumed: ~5 minutes (at 5% scale = 0.25% of traffic)  │
│    = effectively 0.25% of requests affected for 5 min ≈ well within    │
│    monthly 0.1% error budget if releases are infrequent                 │
│                                                                          │
│  Rollback mechanism:                                                     │
│  - ArgoCD: git revert → sync → K8s rolls back to previous RS           │
│  - Timeline: code revert → ArgoCD sync → K8s rollout = ~90 seconds     │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.5.2 Database Migration Safety Protocol

Database migrations are the highest-risk operation in a deployment. A migration that locks a table blocks ALL writes for its duration, causing a direct outage. Two principles govern all migrations:

1. Every migration must be **backward-compatible** (old code must work with new schema).
2. Every migration that touches large tables must be **non-blocking**.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Safe Database Migration Protocol                        │
│                                                                          │
│  Rule 1: All column additions must be nullable or have defaults          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  UNSAFE:  ALTER TABLE documents ADD COLUMN priority INT NOT NULL;  │  │
│  │           (locks table, fails for existing rows)                   │  │
│  │                                                                    │  │
│  │  SAFE:    ALTER TABLE documents ADD COLUMN priority INT DEFAULT 0; │  │
│  │           (metadata-only in PG 11+, zero table lock)              │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Rule 2: Index creation must use CONCURRENTLY                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  UNSAFE:  CREATE INDEX idx_foo ON documents(tenant_id);            │  │
│  │           (full table lock, blocks all reads + writes)             │  │
│  │                                                                    │  │
│  │  SAFE:    CREATE INDEX CONCURRENTLY idx_foo ON documents(tenant_id)│  │
│  │           (no locks, runs in background, takes longer)            │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Rule 3: Column renames via two-phase process                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Phase 1 (Deploy A):                                               │  │
│  │    ADD COLUMN new_name VARCHAR(...)                                │  │
│  │    Deploy code that writes to BOTH old and new columns             │  │
│  │                                                                    │  │
│  │  Phase 2 (Deploy B):                                               │  │
│  │    Deploy code that reads from new_name only                       │  │
│  │    DROP COLUMN old_name                                            │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Rule 4: Large backfills must be batched                                 │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  UNSAFE:  UPDATE documents SET new_col = derive(old_col);          │  │
│  │           (locks all rows, can take hours)                         │  │
│  │                                                                    │  │
│  │  SAFE:    Batch job: UPDATE ... WHERE id > $cursor LIMIT 10000;    │  │
│  │           Runs 10K rows at a time with 100ms sleep between batches │  │
│  │           Takes longer (hours), but never causes an outage         │  │
│  │           Monitored: replication lag checked after each batch      │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Enforcement:                                                            │
│  - Migration linter runs in CI (squawk / pgmigrate rules)               │
│  - Any migration estimated > 1 second on production table size          │
│    is BLOCKED by CI until a safe equivalent is produced                  │
│  - All migrations have rollback scripts (tested in staging first)        │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.5.3 Feature Flags — Decouple Deploy from Release

Feature flags allow code to be deployed to production before it is activated. A bad feature can be disabled in seconds without a redeployment.

```
Deploy new ML model inference code → code is in production but INACTIVE
          │
          ▼
Enable for 1% of documents via flag → monitor extraction quality metrics
          │
          ▼
Enable for 10% → 50% → 100% → Graduate flag (remove from code)
          │
          ▼
If quality degrades at any stage → disable flag in < 1 second
(No deployment, no rollback process, no downtime)
```

This is particularly important for ML model updates, where inference quality regressions are hard to detect with error rate monitoring alone.

---

### G.6 Layer 4 — Detect and Recover Fast

**Problem addressed:** No system is perfectly failure-proof. The key to meeting 99.9% is minimizing MTTR (Mean Time to Recovery). Every minute of undetected failure consumes error budget. Fast detection + automated remediation is what converts a potential 30-minute outage into a 3-minute one.

#### G.6.1 SLO-Aligned Alerting (Alert on What Matters)

Most monitoring alerts on symptoms (CPU, memory, disk). SLO-aligned alerting fires on customer-visible outcomes.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    SLO Burn Rate Alert Thresholds                         │
│                                                                          │
│  Error budget: 0.1% of monthly requests allowed to fail                  │
│  = 43.8 minutes of 100% outage OR proportional partial degradation      │
│                                                                          │
│  Burn rate = how fast the error budget is being consumed                 │
│  Burn rate 1x = consuming budget at exactly the sustainable rate         │
│  Burn rate 10x = consuming 10 months of budget in 1 month               │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Alert 1: CRITICAL — Fast Burn (Page immediately)                │    │
│  │  Condition: burn rate > 14.4x over last 1 hour                   │    │
│  │  Meaning: Will exhaust monthly budget in < 2 days at this rate   │    │
│  │  Action: Wake on-call engineer, incident declared                 │    │
│  │  Example trigger: 15% error rate sustained for 5 minutes         │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Alert 2: WARNING — Slow Burn (Slack notification)               │    │
│  │  Condition: burn rate > 3x over last 6 hours                     │    │
│  │  Meaning: Will exhaust monthly budget in < 10 days               │    │
│  │  Action: Next business day investigation                          │    │
│  │  Example trigger: 0.5% error rate sustained for 3 hours          │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Alert 3: INFO — Budget Depletion Warning                        │    │
│  │  Condition: < 50% of monthly error budget remaining              │    │
│  │  Action: Freeze non-critical deployments, reliability focus      │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Why burn rate over raw error rate:                                      │
│  - A 100% outage at 2AM (low traffic) burns budget slowly               │
│  - A 0.2% error rate at peak (high traffic) burns budget fast           │
│  - Burn rate accounts for traffic volume — a truer measure of impact    │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.6.2 Layered Alert Routing

Different failure severities require different response speeds. Flooding all alerts to the same on-call channel causes alert fatigue and misses real P0s.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Alert Routing Matrix                                   │
│                                                                          │
│  Severity │ Trigger                           │ Channel      │ SLA      │
│  ─────────┼───────────────────────────────────┼──────────────┼────────  │
│  P0        │ API error rate > 5% for > 2 min   │ PagerDuty    │ Ack < 5m │
│  (CRITICAL)│ Full AZ or region outage          │ (phone call) │ Fix < 30m│
│            │ Database primary failure          │              │          │
│            │ SLO burn rate > 14.4×             │              │          │
│  ─────────┼───────────────────────────────────┼──────────────┼────────  │
│  P1        │ API error rate 1–5% for > 5 min   │ PagerDuty    │ Ack <15m │
│  (HIGH)    │ p99 latency > 2× baseline         │ (SMS)        │ Fix < 2h │
│            │ Queue depth > 50K messages        │              │          │
│            │ DB failover detected              │              │          │
│  ─────────┼───────────────────────────────────┼──────────────┼────────  │
│  P2        │ Single pod crash loop             │ Slack        │ Ack < 1h │
│  (MEDIUM)  │ Replica lag > 10s                 │ #alerts-p2   │ Fix < 8h │
│            │ DLQ message count > threshold     │              │          │
│            │ Error budget < 25% remaining      │              │          │
│  ─────────┼───────────────────────────────────┼──────────────┼────────  │
│  P3        │ Slow burn (> 3× over 6h)          │ Slack        │ Next     │
│  (LOW)     │ High queue depth (10K–50K)        │ #alerts-p3   │ business │
│            │ Error budget < 50% remaining      │              │ day      │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.6.3 Health Check Architecture

Health checks are the automated eyes of the system. Misconfigured or absent health checks mean K8s cannot detect and replace failing pods.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Three-Tier Health Check Model                          │
│                                                                          │
│  Tier 1: Liveness Probe                                                  │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Question: "Is this process alive and not deadlocked?"             │  │
│  │  Endpoint: GET /internal/health/live                               │  │
│  │  Response: 200 {"status": "alive"} or the check itself            │  │
│  │  Failure action: K8s KILLS and REPLACES the pod                   │  │
│  │  Config: initialDelaySeconds: 10, periodSeconds: 5,               │  │
│  │          failureThreshold: 3 (15 seconds to kill a bad pod)       │  │
│  │  Checks: process is running, no deadlock, goroutines not stuck    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Tier 2: Readiness Probe                                                 │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Question: "Can this pod serve traffic RIGHT NOW?"                 │  │
│  │  Endpoint: GET /internal/health/ready                              │  │
│  │  Response: 200 if ready, 503 if not                               │  │
│  │  Failure action: K8s REMOVES pod from load balancer endpoints     │  │
│  │  (pod stays alive, just gets no new traffic)                      │  │
│  │  Config: periodSeconds: 5, failureThreshold: 2                    │  │
│  │  Checks: DB connection pool healthy, Redis reachable,             │  │
│  │          queue consumer connected, startup warmup complete         │  │
│  │                                                                    │  │
│  │  KEY: Readiness probe prevents traffic to a pod that just         │  │
│  │  started but hasn't finished loading ML models or warming cache   │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Tier 3: Startup Probe                                                   │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Question: "Has this slow-starting pod finished initialization?"   │  │
│  │  Used for: ML GPU workers (45–90s model loading)                  │  │
│  │  Config: failureThreshold: 30, periodSeconds: 5 (150s grace)      │  │
│  │  Effect: Disables liveness probe until startup completes          │  │
│  │  Without this: liveness probe would kill a pod that's still       │  │
│  │  loading its GPU model, creating an infinite restart loop         │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.6.4 Automated Remediation Runbooks

For the most frequent and well-understood failure modes, automated runbooks trigger before human intervention is needed. These reduce MTTR from minutes to seconds.

| Failure Mode | Detection Signal | Automated Action | Human Required? |
|---|---|---|---|
| Pod crash loop | K8s restart count > 3 in 5m | Cordon node, reschedule pod to new node, alert P2 | If repeats after rescheduling |
| DB connection pool exhaustion | PgBouncer active/max > 90% | Scale up API pods by 20%, alert P1 | If scaling doesn't resolve |
| Queue depth spike (>10K) | SQS ApproximateNumberOfMessages metric | KEDA scales workers, alert P2 | If depth keeps growing |
| DLQ message detected | DLQ watcher poll | Mark document FAILED in DB, send webhook, alert P2 | Manual document review |
| Redis primary failure | ElastiCache event notification | Auto-promote replica, flush rate-limit counters, alert P1 | If data inconsistency detected |
| Replica lag > 30s | `pg_stat_replication` metric | Route all reads to primary temporarily, alert P1 | If lag doesn't recover |
| Canary error rate spike | Prometheus burn rate rule | ArgoCD rollback triggered, alert P1 | Post-mortem after rollback |

#### G.6.5 Chaos Engineering — Validate Failure Assumptions

Untested failure handling code is unreliable failure handling code. Chaos engineering continuously validates that the redundancy and fallback mechanisms actually work.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Chaos Engineering Program                               │
│                                                                          │
│  Tooling: LitmusChaos (K8s-native) + custom AWS fault injection         │
│                                                                          │
│  Weekly automated experiments (run against staging + 1% production):    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Experiment 1: Pod failure                                       │    │
│  │  Action: Kill random API pod                                     │    │
│  │  Expected: K8s replaces pod < 30s, no user-visible errors        │    │
│  │  Pass criteria: error rate < 0.01% spike during replacement      │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Experiment 2: Network partition                                 │    │
│  │  Action: Block network to Redis for 30 seconds                   │    │
│  │  Expected: Circuit breaker opens, fallback to DB direct queries  │    │
│  │  Pass criteria: API remains available, latency increases < 2×    │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Experiment 3: DB replica failure                                │    │
│  │  Action: Terminate one read replica                              │    │
│  │  Expected: Read traffic redistributed to remaining replicas      │    │
│  │  Pass criteria: No read errors, latency within SLO               │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Experiment 4: Poison message injection                          │    │
│  │  Action: Inject malformed document into processing queue         │    │
│  │  Expected: Worker crashes, DLQ catches after 3 retries           │    │
│  │  Pass criteria: Other documents unaffected, DLQ alert fires      │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Quarterly game day (full AZ failover drill):                            │
│  - Manually block all traffic to one AZ                                  │
│  - Measure actual RTO and error rate during and after failover           │
│  - Compare to targets: error rate < 0.1%, recovery < 60s                │
│  - Document delta from targets → remediation work items                  │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.7 Layer 5 — Prevent Human Error

**Problem addressed:** Infrastructure and code failures are the minority of production incidents. Human operational errors — wrong environment, bad config, accidental deletion — are a leading cause of real-world outages.

#### G.7.1 Change Control Gates

Every change to production goes through automated gates that prevent the most common human mistakes.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Production Change Control Flow                         │
│                                                                          │
│  Code Change:                                                            │
│  PR → CI (lint, test, SAST) → peer review required (≥1 approval)        │
│  → canary deployment (not direct to 100%)                                │
│  → automated rollback on health gate failure                             │
│                                                                          │
│  Infrastructure Change (Terraform):                                      │
│  PR → terraform plan review → peer approval → apply with --target       │
│  → staged: staging first, then production                                │
│  → change logged in audit trail                                          │
│                                                                          │
│  Database Migration:                                                     │
│  Migration file → migration linter (CI) → staging apply + test          │
│  → production apply during low-traffic window                            │
│  → rollback script verified before production apply                      │
│                                                                          │
│  Firewall / Security Group Change:                                       │
│  Requires two-person approval (maker + checker)                          │
│  Applied to staging for 24h before production                            │
│  → automated revert if error rate spikes within 1h of change            │
└──────────────────────────────────────────────────────────────────────────┘
```

#### G.7.2 Production Safety Rails

Guardrails that make it structurally harder to cause damage:

| Guardrail | Implementation | Protects Against |
|---|---|---|
| **Immutable infrastructure** | All prod changes via Terraform/ArgoCD; direct SSH to prod nodes blocked | Untracked manual changes that can't be rolled back |
| **Namespace separation** | Staging and production in separate K8s namespaces + separate AWS accounts | Wrong-environment targeting by scripts |
| **Destructive action dry-run** | `kubectl delete`, `terraform destroy`, DB DROP require explicit `--confirm` flag | Accidental resource deletion |
| **DB deletion protection** | RDS deletion protection enabled; requires support ticket to disable | Accidental database deletion |
| **S3 versioning + Object Lock** | All production buckets have versioning enabled; audit logs have Object Lock | Accidental S3 object deletion |
| **IAM least privilege** | Application roles can only READ/WRITE their specific resources; no broad admin | Compromised service account causing cross-system damage |
| **Maintenance window** | DB failover/upgrade scheduled during verified low-traffic window | Unplanned impact during peak hours |
| **Blast radius limits** | KEDA max-scale caps prevent runaway autoscaling from exhausting account limits | Autoscaler bugs creating hundreds of nodes |

---

### G.8 Error Budget Mechanics — Operationalizing 99.9%

The error budget translates the abstract 99.9% target into a concrete operational decision-making framework. It answers: "How much risk can we take today?"

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Error Budget Decision Framework                         │
│                                                                          │
│  Monthly error budget: 43.8 minutes of 100%-impact downtime             │
│  (or proportional partial degradations — 1h at 50% = 30 budget-minutes) │
│                                                                          │
│  Budget State → Engineering Policy:                                      │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Budget remaining: > 50%  (> 21.9 minutes)                      │    │
│  │  Policy: Normal operations                                       │    │
│  │  - Feature deployments proceed on normal cadence                 │    │
│  │  - Risky experiments allowed (chaos, DB migrations)              │    │
│  │  - No engineering restrictions                                    │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Budget remaining: 25–50%  (11–22 minutes)                      │    │
│  │  Policy: Caution                                                 │    │
│  │  - Only bugfix and security releases deployed                    │    │
│  │  - Large feature releases deferred to next month                 │    │
│  │  - No DB migrations on large tables                              │    │
│  │  - Chaos experiments paused                                       │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Budget remaining: 0–25%  (0–11 minutes)                        │    │
│  │  Policy: Reliability freeze                                      │    │
│  │  - All non-critical deployments blocked                          │    │
│  │  - Engineering focus shifts entirely to reliability work         │    │
│  │  - Root cause analysis mandatory for all budget-consuming events │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Budget remaining: 0  (exhausted)                               │    │
│  │  Policy: Feature freeze                                          │    │
│  │  - Zero new feature work until budget resets next month          │    │
│  │  - Mandatory post-mortems on all budget-consuming incidents       │    │
│  │  - Reliability improvements become P0 backlog items              │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Budget resets on the 1st of each calendar month.                        │
│  Budget consumption is measured in real time on the Grafana SLO          │
│  dashboard and reported in the weekly engineering sync.                   │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.9 Availability Contribution Per Component

This table shows the expected availability contribution of each major component after applying the solutions above, and how the architecture achieves the overall 99.9% target.

```
┌──────────────────────────────────────────────────────────────────────────┐
│            Expected Availability Per Component (Post-Solution)            │
│                                                                          │
│  Component            │ Mechanism           │ Expected    │ Downtime/mo  │
│  ─────────────────────┼─────────────────────┼─────────────┼──────────── │
│  API Pods (K8s)        │ 3 AZs, HPA, probes  │ 99.99%      │  ~4 min    │
│  Load Balancer (ALB)   │ Multi-AZ managed    │ 99.99%      │  ~4 min    │
│  PostgreSQL (Multi-AZ) │ Automatic failover  │ 99.95%      │  ~22 min   │
│  Redis Cluster         │ 3-node, auto-promo  │ 99.99%      │  ~4 min    │
│  SQS / Kafka           │ Provider-managed    │ 99.99%      │  ~4 min    │
│  S3                    │ Provider-managed    │ 99.99%+     │  ~4 min    │
│  Processing Workers    │ Queue-buffered,     │ 99.999%*    │  ~0.5 min  │
│                        │ queue absorbs       │             │  (*latency │
│                        │ worker failures     │             │   not avail│
│                        │                     │             │   impact)  │
│                                                                          │
│  Compounded across the full request path (using parallel redundancy     │
│  formula, not serial product):                                           │
│                                                                          │
│  API + LB:            0.9999 × 0.9999 = 99.98%                         │
│  With DB:             99.98% × 0.9995 = 99.93%                          │
│  With Redis fallback: graceful degradation keeps API at ~99.93%         │
│  Deployments (canary): consume ~0.01% budget/month                      │
│  Human error (ops):   consume ~0.02% budget/month (with controls)       │
│                                                                          │
│  Net system availability: ~99.92%                                        │
│  Monthly downtime budget consumed: ~22 minutes                           │
│  Remaining headroom: 43.8 - 22 = 21.8 minutes buffer above 99.9% SLO  │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### G.10 99.9% Availability Checklist

This checklist is the operational gate that must pass before any system component is considered production-ready.

**Infrastructure Redundancy**
- [ ] Every service runs in all 3 AZs with minimum 1 instance per AZ
- [ ] Database has Multi-AZ enabled with automatic failover tested
- [ ] Redis cluster has one node per AZ with automatic promotion
- [ ] Message queues are multi-AZ (SQS inherent; Kafka 3-broker cluster)
- [ ] DR region warm standby is deployed and replication is verified
- [ ] DR failover has been tested end-to-end within the last 90 days

**Failure Isolation**
- [ ] Circuit breakers configured for every downstream dependency
- [ ] Every circuit breaker has a defined fallback behavior (not just failure)
- [ ] Bulkhead thread/connection pools are isolated per dependency
- [ ] Rate limiting enforced per tenant at all 3 tiers
- [ ] Graceful degradation behavior documented per API endpoint

**Deployment Safety**
- [ ] All releases use canary deployment (5% → 25% → 50% → 100%)
- [ ] Automated rollback fires on error rate > 0.5% in canary stage
- [ ] All DB migrations pass the migration linter (no locking operations)
- [ ] Feature flags deployed for every significant behavioral change
- [ ] Blue/green deployment available for all schema-changing migrations

**Observability & Recovery**
- [ ] SLO dashboards live in Grafana with real-time error budget tracking
- [ ] Burn rate alerts configured at 14.4× (P0) and 3× (P3) thresholds
- [ ] Liveness, readiness, and startup probes on every pod
- [ ] Startup probes configured for GPU workers (150s grace period)
- [ ] Automated remediation runbooks for the top 7 failure modes
- [ ] On-call rotation documented with P0 SLA: ack < 5 minutes

**Operational Safety**
- [ ] Production changes require peer review (code + infra)
- [ ] Destructive operations require explicit confirmation flags
- [ ] DB deletion protection and S3 versioning enabled on all production resources
- [ ] Staging environment mirrors production topology
- [ ] Chaos experiments run weekly against staging
- [ ] Quarterly AZ failover drill completed and results documented

---

### G.11 Summary

| Problem Category | Root Cause | Solution Layer | Key Mechanism |
|---|---|---|---|
| **Infrastructure Failure** | AZ outage, node crash, hardware fault | Layer 1: Eliminate SPOFs | Multi-AZ deployment, auto-failover, warm standby DR |
| **Dependency Failure** | Slow DB, Redis split-brain, ES downtime | Layer 2: Isolate Failures | Circuit breakers with fallbacks, bulkhead pools |
| **Traffic Overload** | Viral upload spike, tenant abuse | Layer 2: Contain Failures | Queue buffering, rate limiting, weighted fair queuing |
| **Deployment Regression** | Bad code, DB migration lock, bad config | Layer 3: Safe Deployments | Canary releases, migration linter, feature flags |
| **Slow Detection** | Missing alerts, noisy alert channels | Layer 4: Detect Fast | Burn rate alerting, SLO dashboards, health probes |
| **Human / Operational Error** | Wrong env, accidental delete, bad script | Layer 5: Prevent Error | Change controls, immutable infra, dry-run gates |

**The mathematics of the solution:**

```
Starting point (no redundancy, single-instance):  ~99.74% (26h downtime/yr)
After Layer 1 (Multi-AZ, failover):               ~99.93% (6.1h downtime/yr)
After Layer 2 (Circuit breakers, graceful degrade):~99.95% (4.4h downtime/yr)
After Layer 3 (Canary deploys, safe migrations):   ~99.97% (2.6h downtime/yr)
After Layer 4 (Fast detection, auto-remediation):  ~99.99% (0.9h detected+fixed)
After Layer 5 (Human error controls):              ~99.99% (human ops risk < 5m/mo)

Realized system availability: ~99.92%
Monthly headroom above 99.9% SLO: ~22 minutes of remaining error budget
```

**The core insight:** 99.9% availability is not achieved by making any single component perfect. It is achieved by designing the system so that the failure of any single component — hardware, software, dependency, deployment, or human — does not propagate into a user-visible outage. Every layer above addresses one class of failure that the layer below it cannot prevent.

---

## Appendix H: Subscription & Payment System — Independent Component Architecture

This appendix defines the complete architecture for a subscription-based payment system that monetizes the document extraction features. The payment system is designed as a **fully independent, decoupled component** — it communicates with the core platform through well-defined interfaces (APIs and events) and has its own database, its own service deployments, and its own failure domain. A payment system outage does not cause a document processing outage, and vice versa.

### H.1 Design Principles

| Principle | Implementation |
|---|---|
| **Independent component** | Separate service, separate database, separate deployment pipeline. No shared tables with the core platform. Communicates via async events + synchronous entitlement API only. |
| **Payment provider as source of truth** | Stripe (or equivalent) is the authoritative record for payment state. The platform stores a cache of subscription status for enforcement, but Stripe webhooks are the source of truth. |
| **Entitlements, not direct billing checks** | The core platform never calls Stripe directly. It queries the **Entitlement Service** which resolves "what can this tenant do?" from cached subscription data. |
| **Idempotent and eventually consistent** | Webhook processing is at-least-once. Every handler is idempotent. Subscription state is eventually consistent between Stripe and the local DB (convergence < 30 seconds). |
| **Graceful payment failures** | A failed payment does not instantly lock a tenant out. Grace periods, dunning flows, and progressive degradation give tenants time to resolve payment issues. |
| **Audit-complete** | Every payment event, subscription change, and entitlement decision is logged immutably for financial compliance and dispute resolution. |

### H.2 High-Level Architecture

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                   Payment System — Component Architecture                         │
│                                                                                  │
│  ┌─────────────────────────────────────────────────────────────────────────────┐ │
│  │  EXTERNAL                                                                   │ │
│  │  ┌───────────────────┐  ┌───────────────────────────────────────────────┐   │ │
│  │  │  Tenant Admin UI   │  │  Stripe (Payment Provider)                    │   │ │
│  │  │  (billing portal,  │  │  - Subscription lifecycle                     │   │ │
│  │  │   plan selection,  │  │  - Payment processing (cards, ACH, wire)      │   │ │
│  │  │   invoice history) │  │  - Invoice generation                         │   │ │
│  │  └────────┬──────────┘  │  - Tax calculation (Stripe Tax)               │   │ │
│  │           │              │  - Hosted checkout / customer portal           │   │ │
│  │           │              └──────────┬──────────────┬─────────────────────┘   │ │
│  └───────────┼──────────────────────────┼──────────────┼───────────────────────┘ │
│              │                          │              │                          │
│              ▼                          │              ▼                          │
│  ┌───────────────────────┐              │  ┌────────────────────────────────┐    │
│  │  Billing API Service   │              │  │  Stripe Webhook Ingestion      │    │
│  │                        │              │  │  Service                       │    │
│  │  - Plan selection      │              │  │                                │    │
│  │  - Checkout sessions   │              │  │  - Signature verification      │    │
│  │  - Upgrade/downgrade   │              │  │  - Idempotent event processing │    │
│  │  - Cancel subscription │              │  │  - Event fan-out to internal   │    │
│  │  - Usage queries       │              │  │    services                    │    │
│  │  - Invoice retrieval   │              │  │                                │    │
│  └───────────┬────────────┘              │  └──────────────┬─────────────────┘    │
│              │                           │                 │                      │
│              ▼                           │                 ▼                      │
│  ┌──────────────────────────────────────────────────────────────────────────┐    │
│  │  Subscription Engine (Core Logic)                                        │    │
│  │                                                                          │    │
│  │  - Subscription state machine (H.5)                                      │    │
│  │  - Plan entitlement resolution                                           │    │
│  │  - Usage metering & aggregation                                          │    │
│  │  - Dunning & grace period management                                     │    │
│  │  - Proration calculation                                                 │    │
│  │  - Overage detection                                                     │    │
│  └───────────┬──────────────┬───────────────────────────────┬───────────────┘    │
│              │              │                               │                    │
│              ▼              ▼                               ▼                    │
│  ┌──────────────────┐  ┌──────────────────────┐  ┌───────────────────────────┐  │
│  │  Payment DB       │  │  Entitlement Cache    │  │  Platform Event Bus       │  │
│  │  (PostgreSQL,     │  │  (Redis)              │  │  (Kafka / SNS)            │  │
│  │   SEPARATE from   │  │                       │  │                           │  │
│  │   core platform   │  │  Queried by API       │  │  Events emitted:          │  │
│  │   database)       │  │  Gateway for every    │  │  subscription.activated   │  │
│  │                   │  │  request              │  │  subscription.upgraded    │  │
│  └──────────────────┘  └──────────────────────┘  │  subscription.downgraded  │  │
│                                                    │  subscription.cancelled   │  │
│                                                    │  subscription.past_due    │  │
│                                                    │  entitlements.changed     │  │
│                                                    │  usage.overage_warning    │  │
│                                                    └───────────────────────────┘  │
│              │                                                                    │
│              ▼                                                                    │
│  ┌──────────────────────────────────────────────────────────────────────────┐    │
│  │  CORE PLATFORM (existing services — Appendices A–G)                      │    │
│  │                                                                          │    │
│  │  API Gateway ──► checks entitlement cache before every request           │    │
│  │  Tenant Service ──► updates plan_tier + quotas on entitlements.changed   │    │
│  │  Usage Metering ──► reports extraction counts to Subscription Engine     │    │
│  │                                                                          │    │
│  │  The core platform NEVER calls Stripe directly.                          │    │
│  │  The core platform NEVER reads the payment database.                     │    │
│  └──────────────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────────────┘
```

**Why independent:** If Stripe has an incident or the Billing API is down, the core platform continues processing documents with cached entitlements. Conversely, a core platform outage does not affect billing or invoice generation. The blast radius of each system is contained to its own domain.

### H.3 Subscription Plans & Pricing Model

#### H.3.1 Plan Tiers

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         Subscription Plan Matrix                              │
│                                                                              │
│  ┌────────────────┬────────────────┬────────────────┬─────────────────────┐  │
│  │                │  FREE           │  PRO            │  ENTERPRISE          │  │
│  │                │  $0/mo          │  $299/mo        │  Custom pricing      │  │
│  │                │                 │  (annual: $249) │  (annual contract)   │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Extractions    │ 50/month       │ 5,000/month    │ Unlimited            │  │
│  │ included       │                │                │ (fair-use)           │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Overage rate   │ N/A (hard cap) │ $0.10/extra    │ Negotiated           │  │
│  │                │                │ extraction     │                      │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Uploads/day    │ 10             │ 100            │ Unlimited            │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Max file size  │ 500 MB         │ 2 GB           │ 2 GB                 │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Concurrent     │ 2              │ 20             │ 200                  │  │
│  │ pipeline       │                │                │ (configurable)       │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ API rate limit │ 100 req/min    │ 1,000 req/min  │ 10,000 req/min       │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Webhooks       │ 5              │ 50             │ Unlimited            │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Custom schemas │ 1              │ 20             │ Unlimited            │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Retention      │ 30 days        │ 90 days        │ Custom (up to 7 yr)  │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Encryption     │ Platform key   │ Platform key   │ Per-tenant KMS key   │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Support        │ Community      │ Email (24h SLA)│ Dedicated + Slack    │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Human review   │ N/A            │ 500/month      │ Unlimited            │  │
│  │ queue          │                │                │                      │  │
│  ├────────────────┼────────────────┼────────────────┼─────────────────────┤  │
│  │ Billing model  │ Free           │ Subscription + │ Annual contract +    │  │
│  │                │                │ usage overage  │ committed spend      │  │
│  └────────────────┴────────────────┴────────────────┴─────────────────────┘  │
│                                                                              │
│  Billing cadence:                                                            │
│  - Free: No billing                                                          │
│  - Pro: Monthly or annual (prepaid), overages billed at end of cycle        │
│  - Enterprise: Annual contract, quarterly true-up for overages              │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### H.3.2 Pricing Model Concepts

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Pricing Architecture                                    │
│                                                                          │
│  Base subscription (recurring):                                          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Fixed monthly/annual fee → covers included extraction quota      │  │
│  │  Billed at start of cycle (prepaid)                               │  │
│  │  Stripe: subscription with a single price item                    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                      +                                                   │
│  Usage-based overage (metered):                                          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Extractions beyond included quota → billed per-unit              │  │
│  │  Metered at extraction completion (not upload)                    │  │
│  │  Reported to Stripe via metered billing API                       │  │
│  │  Billed at end of cycle (postpaid, arrears)                       │  │
│  │  Stripe: subscription with metered usage price item               │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Combined invoice:                                                       │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Invoice line 1: Pro Plan - March 2026           $299.00           │  │
│  │  Invoice line 2: 342 additional extractions       $34.20           │  │
│  │                   × $0.10/extraction                               │  │
│  │  Subtotal:                                       $333.20           │  │
│  │  Tax (Stripe Tax):                                $26.66           │  │
│  │  Total:                                          $359.86           │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Proration (mid-cycle plan changes):                                     │
│  - Upgrade (Free→Pro, Pro→Enterprise): immediate access to new          │
│    entitlements, prorated charge for remaining days in cycle             │
│  - Downgrade (Pro→Free): takes effect at end of current billing cycle   │
│    (tenant keeps current entitlements until cycle ends)                  │
│  - Stripe handles proration math automatically                           │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.4 Component Design

#### H.4.1 Billing API Service

The Billing API is the only component that tenant-facing UIs interact with for payment operations. It orchestrates between the tenant, the Subscription Engine, and Stripe.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Billing API Service                                     │
│                                                                          │
│  Deployment: K8s pods (2-5 replicas), separate from core API pods        │
│  Namespace: billing-system                                               │
│  Database: Payment DB (separate PostgreSQL instance)                     │
│                                                                          │
│  Endpoints:                                                              │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  POST /billing/v1/checkout-session                               │    │
│  │  Creates a Stripe Checkout Session for new subscriptions or      │    │
│  │  plan upgrades. Returns a redirect URL to Stripe-hosted checkout.│    │
│  │  Why Stripe Checkout: PCI compliance without handling card data.  │    │
│  │                                                                  │    │
│  │  POST /billing/v1/customer-portal-session                        │    │
│  │  Creates a Stripe Customer Portal session where tenants can      │    │
│  │  update payment methods, view invoices, cancel subscriptions.    │    │
│  │                                                                  │    │
│  │  GET  /billing/v1/subscription                                   │    │
│  │  Returns current subscription status, plan, entitlements,        │    │
│  │  usage-to-date, next billing date.                               │    │
│  │                                                                  │    │
│  │  POST /billing/v1/subscription/change-plan                       │    │
│  │  Initiates plan upgrade or schedules downgrade.                  │    │
│  │  Upgrade: immediate proration via Stripe API.                    │    │
│  │  Downgrade: scheduled at period end via Stripe schedule.         │    │
│  │                                                                  │    │
│  │  POST /billing/v1/subscription/cancel                            │    │
│  │  Schedules cancellation at end of current billing period.        │    │
│  │  Immediate cancellation available with explicit flag.            │    │
│  │                                                                  │    │
│  │  GET  /billing/v1/invoices                                       │    │
│  │  Lists past invoices with PDF download links (from Stripe).      │    │
│  │                                                                  │    │
│  │  GET  /billing/v1/usage                                          │    │
│  │  Returns current-period extraction count, quota remaining,       │    │
│  │  overage status, projected end-of-month overage cost.            │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Authentication: Same JWT as core platform. tenant_id + admin role      │
│  required for all billing operations.                                    │
│  Rate limit: Separate limit from core API (100 req/min per tenant).     │
└──────────────────────────────────────────────────────────────────────────┘
```

#### H.4.2 Stripe Webhook Ingestion Service

This service receives all webhook events from Stripe and translates them into internal platform events. It is the **only entry point** for payment state changes into the system.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Stripe Webhook Ingestion Service                        │
│                                                                          │
│  Stripe ──HTTPS──► Webhook Ingestion Service ──► Subscription Engine     │
│                                                                          │
│  Endpoint: POST /webhooks/stripe (public, Stripe IP whitelist + sig)     │
│                                                                          │
│  Processing Flow:                                                        │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  1. Verify Stripe signature (HMAC-SHA256 with webhook secret)    │    │
│  │     Reject if invalid → 400                                      │    │
│  │                                                                  │    │
│  │  2. Check idempotency (event_id in processed_events table)       │    │
│  │     Already processed → 200 OK (no-op)                           │    │
│  │     New event → proceed                                          │    │
│  │                                                                  │    │
│  │  3. Parse event type and route to handler:                       │    │
│  │     ┌──────────────────────────────────────────────────────────┐ │    │
│  │     │  checkout.session.completed → create_subscription()      │ │    │
│  │     │  customer.subscription.created → activate_subscription() │ │    │
│  │     │  customer.subscription.updated → update_subscription()   │ │    │
│  │     │  customer.subscription.deleted → cancel_subscription()   │ │    │
│  │     │  invoice.paid → record_payment()                         │ │    │
│  │     │  invoice.payment_failed → start_dunning()                │ │    │
│  │     │  customer.updated → update_billing_info()                │ │    │
│  │     │  charge.refunded → process_refund()                      │ │    │
│  │     │  charge.dispute.created → flag_dispute()                 │ │    │
│  │     └──────────────────────────────────────────────────────────┘ │    │
│  │                                                                  │    │
│  │  4. Execute handler within database transaction                  │    │
│  │     - Update subscription/payment state in Payment DB            │    │
│  │     - Mark event as processed (idempotency)                      │    │
│  │     - Emit internal platform event (to Kafka/SNS)                │    │
│  │                                                                  │    │
│  │  5. Return 200 OK to Stripe (must respond within 20 seconds)     │    │
│  │     If processing takes > 15s → accept event, process async      │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Reliability:                                                            │
│  - Stripe retries failed webhooks for up to 72 hours with backoff       │
│  - Idempotent handlers: safe to process same event multiple times        │
│  - Dead-letter: events that fail 5× → DLQ + alert for manual review    │
│  - Reconciliation job: hourly, fetches recent Stripe events via API     │
│    and processes any missed by webhooks (belt-and-suspenders)            │
└──────────────────────────────────────────────────────────────────────────┘
```

#### H.4.3 Subscription Engine (Core Business Logic)

The Subscription Engine is the stateful core of the payment system. It manages the subscription lifecycle, entitlement resolution, usage metering, and dunning.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Subscription Engine — Internal Architecture             │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Subscription Manager                                            │    │
│  │  - Creates/updates/cancels subscription records in Payment DB    │    │
│  │  - Enforces state machine transitions (H.5)                      │    │
│  │  - Handles proration logic for plan changes                      │    │
│  │  - Emits subscription lifecycle events                           │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Entitlement Resolver                                            │    │
│  │  - Translates subscription state → concrete feature entitlements │    │
│  │  - Publishes entitlement set to Redis cache (queried by API GW)  │    │
│  │  - Handles edge cases: grace period, trial, past_due states      │    │
│  │                                                                  │    │
│  │  Input: subscription record (plan, status, add-ons)              │    │
│  │  Output: {                                                       │    │
│  │    tenant_id: "...",                                              │    │
│  │    plan: "pro",                                                   │    │
│  │    extractions_quota: 5000,                                       │    │
│  │    extractions_used: 1842,                                        │    │
│  │    max_upload_size: 2147483648,                                    │    │
│  │    max_uploads_per_day: 100,                                       │    │
│  │    max_concurrent_pipeline: 20,                                    │    │
│  │    rate_limit_rpm: 1000,                                           │    │
│  │    max_webhooks: 50,                                               │    │
│  │    max_schemas: 20,                                                │    │
│  │    features: ["human_review", "custom_schemas", "api_access"],    │    │
│  │    overage_allowed: true,                                          │    │
│  │    overage_rate_cents: 10,                                         │    │
│  │    grace_period_active: false,                                     │    │
│  │    enforced_at: "2026-02-26T10:00:00Z"                            │    │
│  │  }                                                                │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Usage Meter                                                     │    │
│  │  - Consumes extraction.completed events from core platform       │    │
│  │  - Increments per-tenant extraction counter for current period   │    │
│  │  - Tracks against included quota: when exceeded, starts counting │    │
│  │    overage units                                                 │    │
│  │  - Reports metered usage to Stripe at end of billing cycle       │    │
│  │  - Emits usage.overage_warning when 80% and 100% of quota used  │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Dunning Manager                                                 │    │
│  │  - Activated when invoice.payment_failed webhook received        │    │
│  │  - Orchestrates retry schedule and tenant communication          │    │
│  │  - Manages progressive feature degradation during grace period   │    │
│  │  - Escalates to subscription cancellation after exhausting       │    │
│  │    dunning sequence                                              │    │
│  └──────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────┘
```

#### H.4.4 Entitlement Cache (Redis)

The Entitlement Cache is the performance-critical interface between the payment system and the core platform. The API Gateway checks it on every request.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Entitlement Enforcement Flow                           │
│                                                                          │
│  Client ──► API Gateway ──► Redis Entitlement Cache ──► Route or Reject │
│                                                                          │
│  Redis key: entitlements:{tenant_id}                                     │
│  TTL: 5 minutes (auto-refresh by Subscription Engine on any change)     │
│  Format: JSON hash of all entitlements (see H.4.3 output)               │
│                                                                          │
│  Enforcement at API Gateway (per-request, <1ms):                         │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  1. Extract tenant_id from JWT                                   │    │
│  │  2. GET entitlements:{tenant_id} from Redis                      │    │
│  │  3. Check request against entitlements:                          │    │
│  │                                                                  │    │
│  │     POST /uploads → check: uploads_today < max_uploads_per_day   │    │
│  │                     check: file_size < max_upload_size            │    │
│  │     POST /extractions → check: plan includes extraction feature  │    │
│  │     POST /schemas → check: schema_count < max_schemas            │    │
│  │     All requests → check: rate_limit_rpm not exceeded            │    │
│  │     All requests → check: subscription status is active or       │    │
│  │                    trialing or grace_period                       │    │
│  │                                                                  │    │
│  │  4. If allowed → route to backend service                        │    │
│  │     If denied → 403 with body:                                   │    │
│  │     {                                                            │    │
│  │       "error": "quota_exceeded",                                 │    │
│  │       "detail": "Monthly extraction limit reached (5000/5000)",  │    │
│  │       "upgrade_url": "https://app.platform.com/billing/upgrade", │    │
│  │       "current_plan": "pro",                                     │    │
│  │       "limit": 5000,                                             │    │
│  │       "used": 5000                                               │    │
│  │     }                                                            │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Cache miss handling:                                                    │
│  - If Redis is down → API Gateway queries Subscription Engine directly  │
│  - If both down → use cached entitlements from last-known state         │
│    (fail-open with last-known entitlements, never fail-closed on cache  │
│    miss — a payment system outage must not block document processing)   │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.5 Subscription Lifecycle State Machine

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Subscription State Machine                              │
│                                                                          │
│                                                                          │
│              ┌──────────────┐                                            │
│              │  no_subscription│ (Tenant exists, no paid plan)            │
│              └──────┬───────┘                                            │
│                     │ checkout.session.completed                         │
│                     ▼                                                    │
│              ┌──────────────┐                                            │
│       ┌─────►│   trialing    │ (Optional: 14-day free trial of Pro)      │
│       │      └──────┬───────┘                                            │
│       │             │ trial_end (auto-convert if payment method on file) │
│       │             ▼                                                    │
│       │      ┌──────────────┐                                            │
│       │      │    active     │◄──────────────────────────────────────┐   │
│       │      │              │ invoice.paid (renewal successful)      │   │
│       │      └──┬───┬───┬──┘                                        │   │
│       │         │   │   │                                            │   │
│       │         │   │   │ invoice.payment_failed                     │   │
│       │         │   │   ▼                                            │   │
│       │         │   │ ┌──────────────┐                               │   │
│       │         │   │ │  past_due     │ (Payment failed, grace period │   │
│       │         │   │ │              │  begins: 7 days)              │   │
│       │         │   │ └──┬───────┬──┘                               │   │
│       │         │   │    │       │                                    │   │
│       │         │   │    │       │ payment succeeds during grace     │   │
│       │         │   │    │       └────────────────────────────────────┘   │
│       │         │   │    │                                               │
│       │         │   │    │ grace period expires (7 days, all retries     │
│       │         │   │    │ exhausted)                                    │
│       │         │   │    ▼                                               │
│       │         │   │ ┌──────────────┐                                   │
│       │         │   │ │  unpaid       │ (Service degraded: read-only     │
│       │         │   │ │              │  access, no new extractions)     │
│       │         │   │ └──┬───────┬──┘                                   │
│       │         │   │    │       │ payment succeeds                      │
│       │         │   │    │       └───────────────────────────────────┐   │
│       │         │   │    │                                           │   │
│       │         │   │    │ 30 days unpaid (no payment resolution)    │   │
│       │         │   │    ▼                                           │   │
│       │         │   │ ┌──────────────┐                               │   │
│       │         │   │ │  cancelled    │ (Subscription ended)         │   │
│       │         │   │ │              │                               │   │
│       │         │   │ └──────┬──────┘                               │   │
│       │         │   │        │ re-subscribe                          │   │
│       │         │   │        └──────────────────────────────────┐    │   │
│       │         │   │                                           │    │   │
│       │         │   │ tenant requests cancellation              │    │   │
│       │         │   ▼                                           │    │   │
│       │         │ ┌──────────────────┐                          │    │   │
│       │         │ │ pending_cancel    │ (Active until period end)│    │   │
│       │         │ │                  │                          │    │   │
│       │         │ └──────┬──────────┘                          │    │   │
│       │         │        │ billing period ends                  │    │   │
│       │         │        ▼                                      │    │   │
│       │         │      cancelled ◄──────────────────────────────┘    │   │
│       │         │                                                    │   │
│       │         │ upgrade / downgrade                                │   │
│       │         ▼                                                    │   │
│       │  ┌──────────────┐                                            │   │
│       │  │ plan_changing │ (Upgrade: immediate. Downgrade: scheduled) │   │
│       │  └──────┬───────┘                                            │   │
│       │         │ plan change applied                                │   │
│       │         └───────────────────────────────────────────────┐    │   │
│       │                                                         │    │   │
│       │                                                         ▼    │   │
│       └─────────────────────────────────────────────────────► active ─┘   │
│                                                                          │
└──────────────────────────────────────────────────────────────────────────┘
```

**Entitlements per state:**

| State | Extraction Access | Upload Access | API Access | Data Access |
|---|---|---|---|---|
| `no_subscription` | Free tier only (50/mo) | Free tier limits | Free tier rate | Full (own data) |
| `trialing` | Pro tier entitlements | Pro tier limits | Pro tier rate | Full |
| `active` | Per plan | Per plan | Per plan | Full |
| `past_due` | Per plan (grace period) | Per plan (grace period) | Per plan | Full |
| `unpaid` | Blocked (0) | Blocked (0) | Read-only | Read-only (download existing) |
| `pending_cancel` | Per plan (until period end) | Per plan | Per plan | Full |
| `cancelled` | Free tier fallback | Free tier limits | Free tier rate | 30-day download window |

### H.6 Dunning & Failed Payment Handling

When a payment fails, the system must balance revenue recovery against user experience. Locking a tenant out instantly on first payment failure would violate the 99.9% availability contract from their perspective.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Dunning Sequence                                        │
│                                                                          │
│  Day 0: invoice.payment_failed received                                  │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Status: active → past_due                                         │  │
│  │  Action:                                                           │  │
│  │  - Send email: "Payment failed — please update payment method"     │  │
│  │  - In-app banner: "Action required: payment issue"                 │  │
│  │  - Stripe auto-retry: attempt 2 in 3 days                         │  │
│  │  Impact: NONE — full service continues during grace period         │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Day 3: Stripe retry #2 fails                                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Action:                                                           │  │
│  │  - Send email: "Second payment attempt failed"                     │  │
│  │  - Stripe auto-retry: attempt 3 in 5 days (day 8)                 │  │
│  │  Impact: NONE — full service continues                             │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Day 7: Grace period expires (still past_due)                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Status: past_due → unpaid                                         │  │
│  │  Action:                                                           │  │
│  │  - Send email: "Service degraded — update payment to restore"      │  │
│  │  - Emit entitlements.changed event with degraded entitlements     │  │
│  │  Impact: New extractions and uploads BLOCKED                       │  │
│  │  Existing data: still accessible (read-only)                       │  │
│  │  API access: read-only (GET endpoints only)                        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Day 8: Stripe retry #3 fails                                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Action:                                                           │  │
│  │  - Send final email: "Subscription will be cancelled in 22 days"  │  │
│  │  - Admin-only API access for billing operations                    │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Day 30: All retries exhausted, no payment received                      │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Status: unpaid → cancelled                                        │  │
│  │  Action:                                                           │  │
│  │  - Cancel Stripe subscription                                      │  │
│  │  - Send email: "Subscription cancelled — data retained for 30 days"│  │
│  │  - Tenant downgraded to Free tier entitlements                     │  │
│  │  - Data retained for 30 days (then retention policy applies)       │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  At ANY point: tenant updates payment method and pays → active           │
│  Recovery is immediate: entitlements restored within 30 seconds.         │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.7 Usage Metering Architecture

The usage meter tracks extraction consumption for overage billing. It must be accurate (it directly affects invoices), durable (no lost counts), and performant (called on every extraction completion).

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Usage Metering Pipeline                                 │
│                                                                          │
│  Core Platform                          Payment System                   │
│  ┌────────────────────┐                ┌────────────────────────────┐    │
│  │ Extraction worker   │                │  Usage Meter Service        │    │
│  │ completes document  │                │                            │    │
│  │                     │   Kafka /      │  1. Consume event           │    │
│  │ Emits event:        │   SNS event    │  2. Dedup by extraction_id │    │
│  │ extraction.completed├──────────────► │  3. INCR usage counter in  │    │
│  │ {                   │                │     Redis + write to DB     │    │
│  │   tenant_id,        │                │  4. Check: over quota?      │    │
│  │   extraction_id,    │                │     Yes → emit overage event│    │
│  │   document_id,      │                │     At 80% → emit warning  │    │
│  │   timestamp         │                │  5. At billing cycle end:   │    │
│  │ }                   │                │     report overage to Stripe│    │
│  └────────────────────┘                │     via Usage Record API    │    │
│                                         └────────────────────────────┘    │
│                                                                          │
│  Redis counter: usage:{tenant_id}:{period}  (e.g., usage:tnt_123:2026-03)│
│  Backed by: usage_records table in Payment DB (durable ledger)           │
│                                                                          │
│  Accuracy guarantees:                                                    │
│  - At-least-once consumption from Kafka (consumer group commits)         │
│  - Deduplication by extraction_id prevents double-counting              │
│  - Redis counter is the hot path; DB is the durable record              │
│  - Reconciliation job: hourly, compares Redis counter to DB count        │
│    and to core platform's usage_summaries table. Discrepancies alert.   │
│                                                                          │
│  Stripe reporting:                                                       │
│  - Overages reported via Stripe Meter Events API                         │
│  - Reported incrementally (not at end of cycle) so Stripe invoice       │
│    is always close to real-time                                          │
│  - Final reconciliation at cycle end before invoice finalization         │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.8 Payment Database Schema

The payment database is a **separate PostgreSQL instance** from the core platform database. No foreign keys cross the boundary. The only shared identifier is `tenant_id` (UUID), which is an application-level reference, not a database-level FK.

```sql
-- ============================================================
-- PAYMENT DATABASE — INDEPENDENT SCHEMA
-- Separate PostgreSQL instance from core platform
-- ============================================================

-- Stripe customer mapping
CREATE TABLE customers (
    customer_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL UNIQUE,            -- references core platform tenant
    stripe_customer_id VARCHAR(64) NOT NULL UNIQUE,   -- cus_xxxxx
    email            VARCHAR(320) NOT NULL,
    name             VARCHAR(256),
    currency         CHAR(3) NOT NULL DEFAULT 'USD',  -- ISO 4217
    tax_exempt       BOOLEAN NOT NULL DEFAULT false,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Subscription plans (platform-defined, not tenant-specific)
CREATE TABLE plans (
    plan_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stripe_price_id  VARCHAR(64) NOT NULL UNIQUE,     -- price_xxxxx
    name             VARCHAR(64) NOT NULL,             -- "Pro Monthly", "Pro Annual"
    tier             VARCHAR(16) NOT NULL,             -- free / pro / enterprise
    billing_interval VARCHAR(8) NOT NULL,              -- month / year
    base_price_cents INTEGER NOT NULL,                 -- 29900 = $299.00
    currency         CHAR(3) NOT NULL DEFAULT 'USD',

    -- Included quotas
    extractions_included   INTEGER NOT NULL,           -- 5000 for Pro
    max_uploads_per_day    INTEGER NOT NULL,
    max_document_size_bytes BIGINT NOT NULL,
    max_concurrent_pipeline INTEGER NOT NULL,
    rate_limit_rpm         INTEGER NOT NULL,
    max_webhooks           INTEGER NOT NULL,
    max_schemas            INTEGER NOT NULL,
    retention_days         INTEGER NOT NULL,

    -- Overage pricing
    overage_enabled        BOOLEAN NOT NULL DEFAULT false,
    overage_price_cents    INTEGER,                    -- 10 = $0.10 per extraction
    stripe_metered_price_id VARCHAR(64),               -- price_xxxxx (metered)

    -- Feature flags
    features         TEXT[] NOT NULL DEFAULT '{}',     -- ["human_review","custom_schemas"]

    is_active        BOOLEAN NOT NULL DEFAULT true,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT valid_tier CHECK (tier IN ('free', 'pro', 'enterprise')),
    CONSTRAINT valid_interval CHECK (billing_interval IN ('month', 'year'))
);

-- Subscriptions (one active subscription per tenant)
CREATE TABLE subscriptions (
    subscription_id  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id      UUID NOT NULL REFERENCES customers(customer_id),
    tenant_id        UUID NOT NULL,
    plan_id          UUID NOT NULL REFERENCES plans(plan_id),
    stripe_subscription_id VARCHAR(64) NOT NULL UNIQUE, -- sub_xxxxx

    -- State machine (see H.5)
    status           VARCHAR(24) NOT NULL DEFAULT 'active',
                     -- trialing / active / past_due / unpaid
                     -- / pending_cancel / cancelled / plan_changing

    -- Period tracking
    current_period_start TIMESTAMPTZ NOT NULL,
    current_period_end   TIMESTAMPTZ NOT NULL,
    trial_end            TIMESTAMPTZ,

    -- Cancellation
    cancel_at_period_end BOOLEAN NOT NULL DEFAULT false,
    cancelled_at         TIMESTAMPTZ,
    cancellation_reason  TEXT,

    -- Plan change (pending downgrade)
    pending_plan_id  UUID REFERENCES plans(plan_id),  -- NULL unless downgrade pending
    pending_change_at TIMESTAMPTZ,                    -- when the change takes effect

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT valid_sub_status CHECK (status IN (
        'trialing', 'active', 'past_due', 'unpaid',
        'pending_cancel', 'cancelled', 'plan_changing'
    ))
);
CREATE INDEX idx_subscriptions_tenant ON subscriptions (tenant_id);
CREATE INDEX idx_subscriptions_stripe ON subscriptions (stripe_subscription_id);
CREATE INDEX idx_subscriptions_status ON subscriptions (status)
    WHERE status NOT IN ('cancelled');

-- Usage records (durable extraction count ledger)
CREATE TABLE usage_records (
    record_id        BIGSERIAL PRIMARY KEY,
    tenant_id        UUID NOT NULL,
    subscription_id  UUID NOT NULL REFERENCES subscriptions(subscription_id),
    period_start     TIMESTAMPTZ NOT NULL,
    period_end       TIMESTAMPTZ NOT NULL,

    extraction_id    UUID NOT NULL,                   -- from core platform event
    document_id      UUID NOT NULL,

    counted_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (tenant_id, extraction_id)                 -- deduplication
) PARTITION BY RANGE (counted_at);
-- Monthly partitions, retained 13 months (current + 12 historical)
CREATE INDEX idx_usage_tenant_period ON usage_records (tenant_id, period_start, period_end);

-- Usage summaries per billing period (aggregated from usage_records)
CREATE TABLE billing_usage_summaries (
    summary_id       BIGSERIAL PRIMARY KEY,
    tenant_id        UUID NOT NULL,
    subscription_id  UUID NOT NULL REFERENCES subscriptions(subscription_id),
    period_start     TIMESTAMPTZ NOT NULL,
    period_end       TIMESTAMPTZ NOT NULL,

    extractions_included INTEGER NOT NULL,            -- from plan at time of period
    extractions_used     INTEGER NOT NULL DEFAULT 0,
    extractions_overage  INTEGER NOT NULL DEFAULT 0,

    overage_reported_to_stripe BOOLEAN NOT NULL DEFAULT false,
    stripe_usage_record_id     VARCHAR(64),            -- Stripe usage record ref

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (tenant_id, period_start)
);

-- Payments (record of every successful payment and refund)
CREATE TABLE payments (
    payment_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id      UUID NOT NULL REFERENCES customers(customer_id),
    tenant_id        UUID NOT NULL,
    subscription_id  UUID REFERENCES subscriptions(subscription_id),

    stripe_invoice_id   VARCHAR(64),                  -- in_xxxxx
    stripe_charge_id    VARCHAR(64),                  -- ch_xxxxx
    stripe_payment_intent_id VARCHAR(64),             -- pi_xxxxx

    amount_cents     INTEGER NOT NULL,
    currency         CHAR(3) NOT NULL DEFAULT 'USD',
    status           VARCHAR(16) NOT NULL,
                     -- succeeded / failed / refunded / disputed
    payment_method   VARCHAR(32),                     -- card / ach / wire

    -- Breakdown
    base_amount_cents    INTEGER,                     -- subscription portion
    overage_amount_cents INTEGER,                     -- usage portion
    tax_amount_cents     INTEGER,

    invoice_pdf_url  VARCHAR(512),                    -- Stripe-hosted PDF

    paid_at          TIMESTAMPTZ,
    refunded_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT valid_payment_status CHECK (status IN (
        'succeeded', 'failed', 'refunded', 'disputed'
    ))
);
CREATE INDEX idx_payments_tenant ON payments (tenant_id, created_at DESC);
CREATE INDEX idx_payments_stripe_invoice ON payments (stripe_invoice_id);

-- Stripe webhook event log (idempotency + audit trail)
CREATE TABLE stripe_events (
    stripe_event_id  VARCHAR(64) PRIMARY KEY,         -- evt_xxxxx (from Stripe)
    event_type       VARCHAR(64) NOT NULL,
    api_version      VARCHAR(16),
    processed        BOOLEAN NOT NULL DEFAULT false,
    processing_error TEXT,
    payload_json     JSONB NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at     TIMESTAMPTZ
) PARTITION BY RANGE (received_at);
-- Monthly partitions, retained 90 days
CREATE INDEX idx_events_unprocessed ON stripe_events (received_at)
    WHERE processed = false;

-- Dunning log (tracks each step of failed payment recovery)
CREATE TABLE dunning_log (
    log_id           BIGSERIAL PRIMARY KEY,
    subscription_id  UUID NOT NULL REFERENCES subscriptions(subscription_id),
    tenant_id        UUID NOT NULL,

    event_type       VARCHAR(32) NOT NULL,
                     -- payment_failed / retry_scheduled / retry_failed
                     -- / grace_expired / service_degraded / cancelled
                     -- / payment_recovered
    retry_number     SMALLINT,
    stripe_invoice_id VARCHAR(64),

    notification_sent BOOLEAN NOT NULL DEFAULT false,
    notification_channel VARCHAR(16),                 -- email / in_app / both

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_dunning_tenant ON dunning_log (tenant_id, created_at DESC);
CREATE INDEX idx_dunning_subscription ON dunning_log (subscription_id, created_at DESC);

-- Billing audit log (all billing-related actions for financial compliance)
CREATE TABLE billing_audit_log (
    event_id         CHAR(26) NOT NULL,               -- ULID
    timestamp        TIMESTAMPTZ NOT NULL,

    tenant_id        UUID NOT NULL,
    actor_type       VARCHAR(16) NOT NULL,             -- user / system / stripe
    actor_id         VARCHAR(64) NOT NULL,

    action           VARCHAR(64) NOT NULL,
                     -- subscription.created / subscription.upgraded
                     -- / subscription.cancelled / payment.succeeded
                     -- / payment.failed / refund.issued / plan.changed
                     -- / overage.reported / dunning.started
    resource_type    VARCHAR(32) NOT NULL,             -- subscription / payment / plan
    resource_id      VARCHAR(128),

    detail           JSONB,                            -- action-specific metadata
    result           VARCHAR(8) NOT NULL,              -- success / failure

    PRIMARY KEY (timestamp, event_id)
) PARTITION BY RANGE (timestamp);
-- Monthly partitions, retained 7 years (financial compliance)
CREATE INDEX idx_billing_audit_tenant ON billing_audit_log (tenant_id, timestamp DESC);
CREATE INDEX idx_billing_audit_action ON billing_audit_log (action, timestamp DESC);
```

### H.9 Integration with Core Platform

The payment system and core platform communicate through exactly three interfaces. No other coupling exists.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                  Integration Points (3 interfaces only)                    │
│                                                                          │
│  Interface 1: Entitlement Cache (Redis, read by API Gateway)             │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Direction: Payment System → Redis ← API Gateway (core)           │  │
│  │  Pattern: Write-through cache                                     │  │
│  │  Key: entitlements:{tenant_id}                                    │  │
│  │  Written by: Subscription Engine (on any subscription change)     │  │
│  │  Read by: API Gateway (every request)                             │  │
│  │  TTL: 5 minutes (safety net; updated actively on change)          │  │
│  │                                                                    │  │
│  │  Contract: JSON object with all quota/feature/rate-limit values   │  │
│  │  (schema defined in H.4.3)                                        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Interface 2: Usage Events (Kafka/SNS, core → payment)                  │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Direction: Core Platform → Kafka → Usage Meter (payment)         │  │
│  │  Event: extraction.completed                                      │  │
│  │  Payload: { tenant_id, extraction_id, document_id, timestamp }    │  │
│  │  Consumed by: Usage Meter Service                                 │  │
│  │  Guarantee: At-least-once (Kafka consumer group, deduped by       │  │
│  │  extraction_id in usage_records table)                            │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  Interface 3: Subscription Lifecycle Events (Kafka/SNS, payment → core) │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Direction: Payment System → Kafka → Core Platform                │  │
│  │  Events:                                                          │  │
│  │  - entitlements.changed   (core updates tenant quotas + plan_tier)│  │
│  │  - subscription.activated (tenant service provisions resources)   │  │
│  │  - subscription.cancelled (tenant service starts offboard timer)  │  │
│  │  - usage.overage_warning  (optional: in-app notification)        │  │
│  │                                                                    │  │
│  │  Core platform consumer updates:                                  │  │
│  │  - tenants.plan_tier                                              │  │
│  │  - tenants.max_uploads_per_day                                    │  │
│  │  - tenants.max_concurrent_pipeline                                │  │
│  │  - tenants.rate_limit_rpm                                         │  │
│  │  - tenants.max_webhooks                                           │  │
│  │  - tenants.encryption_mode (enterprise → per-tenant KMS)         │  │
│  │                                                                    │  │
│  │  This is an eventually consistent update. The entitlement cache   │  │
│  │  (Interface 1) provides immediate enforcement; the DB update      │  │
│  │  ensures persistence.                                             │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  What is NOT an interface:                                               │
│  ✗ No shared database tables between payment and core                   │
│  ✗ No direct Stripe API calls from core platform services               │
│  ✗ No synchronous HTTP calls from core platform to Billing API          │
│    during document processing (would create coupling + latency)         │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.10 Checkout & Upgrade Flow (End to End)

```
Tenant Admin              Billing API        Stripe              Subscription Engine
    │                         │                 │                        │
    │ 1. Select Pro plan      │                 │                        │
    │ POST /billing/v1/       │                 │                        │
    │   checkout-session      │                 │                        │
    │ {plan: "pro_monthly"}   │                 │                        │
    │────────────────────────►│                 │                        │
    │                         │ 2. Create Stripe│                        │
    │                         │ Checkout Session│                        │
    │                         │────────────────►│                        │
    │                         │                 │                        │
    │ 3. Redirect URL         │◄────────────────│                        │
    │◄────────────────────────│                 │                        │
    │                         │                 │                        │
    │ 4. Tenant enters card   │                 │                        │
    │ on Stripe Checkout page │                 │                        │
    │ (PCI-compliant hosted)  │                 │                        │
    │─────────────────────────────────────────►│                        │
    │                         │                 │                        │
    │ 5. Stripe processes     │                 │                        │
    │ payment                 │                 │                        │
    │                         │                 │ 6. Webhook:            │
    │                         │                 │ checkout.session       │
    │                         │                 │ .completed             │
    │                         │                 │───────────────────────►│
    │                         │                 │                        │
    │                         │                 │ 7. Webhook:            │
    │                         │                 │ customer.subscription  │
    │                         │                 │ .created               │
    │                         │                 │───────────────────────►│
    │                         │                 │                        │
    │                         │                 │                        │ 8. Update Payment DB:
    │                         │                 │                        │    subscription=active
    │                         │                 │                        │    plan=pro_monthly
    │                         │                 │                        │
    │                         │                 │                        │ 9. Update Redis:
    │                         │                 │                        │    entitlements:{tenant}
    │                         │                 │                        │    = Pro entitlements
    │                         │                 │                        │
    │                         │                 │                        │ 10. Emit event:
    │                         │                 │                        │    entitlements.changed
    │                         │                 │                        │    → Kafka
    │                         │                 │                        │
    │ 11. Redirect to app     │                 │                        │
    │ (success URL)           │                 │                        │
    │◄─────────────────────────────────────────│                        │
    │                         │                 │                        │
    │ 12. Next API call:      │                 │                        │
    │ API GW checks Redis     │                 │                        │
    │ → Pro entitlements      │                 │                        │
    │ → Full Pro access       │                 │                        │
    │ immediately             │                 │                        │
```

**Latency of entitlement activation:** From Stripe payment success to the tenant having Pro access in the API Gateway: **< 5 seconds** (Stripe webhook delivery + handler processing + Redis write).

### H.11 Deployment Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Payment System Deployment Topology                      │
│                                                                          │
│  Kubernetes Namespace: billing-system (separate from core-platform)      │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Billing API Service                                             │    │
│  │  Pods: 2–5 (HPA on CPU, min 2 for HA)                           │    │
│  │  Resources: 0.5 vCPU, 512MB per pod                              │    │
│  │  Ingress: via shared ALB, path /billing/*                        │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Stripe Webhook Ingestion Service                                │    │
│  │  Pods: 2–3 (min 2 for HA, must always be available for Stripe)  │    │
│  │  Ingress: via shared ALB, path /webhooks/stripe                  │    │
│  │  Must respond to Stripe within 20 seconds                        │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Subscription Engine (internal service, no external ingress)     │    │
│  │  Pods: 2–3                                                       │    │
│  │  Kafka consumer group: billing-subscription-engine               │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Usage Meter Service (Kafka consumer)                            │    │
│  │  Pods: 2–5 (KEDA: scale on Kafka consumer lag)                   │    │
│  │  Consumer group: billing-usage-meter                              │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │  Reconciliation Worker (CronJob, not always-on)                  │    │
│  │  Schedule: hourly                                                 │    │
│  │  - Syncs missed Stripe events via Stripe Events API              │    │
│  │  - Compares Redis entitlement cache to Payment DB source          │    │
│  │  - Compares usage counters (Redis vs DB vs core platform)        │    │
│  │  - Alerts on any discrepancies                                    │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Database: Payment DB (RDS PostgreSQL, r6g.xlarge, Multi-AZ)            │
│  Separate instance from core platform DB.                                │
│  Smaller instance: billing workload is low volume compared to core.     │
│                                                                          │
│  Shared infrastructure (same as core):                                   │
│  - Redis cluster (entitlement cache shares existing Redis)              │
│  - Kafka cluster (billing topics on existing Kafka)                     │
│  - Secrets Manager (Stripe API keys, webhook secrets)                   │
└──────────────────────────────────────────────────────────────────────────┘
```

### H.12 Security Considerations

| Concern | Solution |
|---|---|
| **PCI compliance** | Platform never handles raw card data. All payment collection via Stripe Checkout (Stripe-hosted, PCI DSS Level 1). Platform is PCI SAQ-A eligible. |
| **Stripe API keys** | Stored in AWS Secrets Manager. Rotated every 90 days. Only Billing API and Webhook Ingestion pods have IAM access. |
| **Webhook authenticity** | Every Stripe webhook verified via HMAC-SHA256 signature before processing. Replay protection via timestamp verification (reject events > 5 min old). |
| **Billing data access** | Only `admin` role users can access billing endpoints. Enforced at API Gateway via JWT role check. |
| **Payment DB access** | Only billing-system namespace pods can connect (K8s NetworkPolicy + DB security group). Core platform pods have zero access. |
| **Invoice/receipt data** | Stored in Stripe. Platform only caches references (stripe_invoice_id) and amounts. No sensitive financial data stored locally beyond what Stripe webhooks provide. |
| **Refund authorization** | Refunds require admin role + are logged in billing_audit_log. Automated refunds only via Stripe dispute flow. |
| **Financial audit trail** | billing_audit_log is append-only, partitioned, retained 7 years. Every payment, subscription change, and entitlement decision recorded. |

### H.13 Failure Modes & Resilience

| Failure Mode | Impact | Mitigation |
|---|---|---|
| **Stripe outage** | Cannot create new subscriptions or process payments | Existing entitlements cached in Redis. All current tenants continue operating. New signups queue until Stripe recovers. |
| **Payment DB outage** | Billing API returns errors; webhook processing queued | Stripe retries webhooks for 72h. Entitlement cache in Redis continues serving. Core platform fully operational. |
| **Webhook delivery delayed** | Subscription state stale in local DB | Hourly reconciliation job catches up from Stripe Events API. TTL on entitlement cache forces re-fetch. |
| **Usage Meter consumer lag** | Usage count temporarily behind real-time | Overage billing is end-of-cycle; lag is acceptable. Reconciliation job corrects before invoice finalization. |
| **Redis entitlement cache miss** | API Gateway cannot check entitlements | Fallback: query Subscription Engine directly. If both down: use last-known cached entitlements (fail-open). |
| **Double webhook delivery** | Risk of duplicate processing | Idempotent handlers keyed on stripe_event_id. Safe to process same event multiple times. |
| **Billing API pod crash** | Tenant cannot manage subscription | K8s replaces pod. Min 2 replicas. Stripe Customer Portal provides backup self-service. |

### H.14 Cost Estimate (Payment Subsystem)

```
┌──────────────────────────────────────────────────────────────────────┐
│             Monthly Cost — Payment Subsystem                          │
│                                                                      │
│  Component                          │  Monthly Cost                  │
│  ───────────────────────────────────┼──────────────────────────────  │
│  Payment DB (r6g.xlarge, Multi-AZ)  │  $580                         │
│  K8s Pods (Billing API, Webhook,    │  $340                         │
│    Subscription Engine, Usage Meter)│  (~10 pods × m6i.large share) │
│  Stripe fees (2.9% + $0.30/txn)    │  Variable (% of revenue)      │
│  Kafka (shared cluster, 3 topics)   │  ~$50 incremental             │
│  Secrets Manager (5 secrets)        │  ~$3                          │
│  ───────────────────────────────────┼──────────────────────────────  │
│  Infrastructure total               │  ~$973/month                   │
│  (excludes Stripe processing fees)  │                                │
│                                                                      │
│  Stripe processing fees at scale:                                    │
│  10K Pro subscribers × $299/mo = $2.99M revenue                     │
│  Stripe fee: 2.9% + $0.30 = ~$87K/month                            │
│  (negotiate volume discount at this scale: ~2.2% achievable)        │
└──────────────────────────────────────────────────────────────────────┘
```

### H.15 Key Design Decisions & Trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| **Stripe as payment provider** (not custom payment processing) | PCI compliance handled by Stripe. Hosted checkout eliminates card data liability. Mature subscription/metering APIs. Tax calculation built in. | 2.9% + $0.30 per transaction (negotiable at volume). Dependency on Stripe SLA. Mitigated by caching entitlements for continued operation during Stripe outages. |
| **Separate database** for payment system | Independent failure domain. Payment DB outage does not affect document processing. Separate scaling, backup, and retention policies. | Cannot JOIN payment data with core platform data in a single query. Acceptable because billing queries are separate from document queries. |
| **Entitlement cache in Redis** (not synchronous DB check) | Sub-millisecond enforcement on every API request. No latency added to document processing path. | Eventually consistent with source-of-truth (Payment DB). Convergence < 30 seconds. Acceptable because entitlement changes are infrequent (plan changes, not per-request). |
| **Event-driven usage metering** (not synchronous counter increment) | Decouples extraction workers from billing system. Extraction latency unaffected by billing. | Usage count is eventually consistent (seconds of lag). Acceptable for end-of-cycle billing. Reconciliation job ensures accuracy before invoice. |
| **Fail-open on cache miss** (not fail-closed) | A billing system outage must never block document processing. Revenue loss from a few over-quota extractions is far less costly than platform downtime. | A tenant could exceed quota during a billing outage. Mitigated by reconciliation and post-hoc overage billing. |
| **Stripe Checkout** (not embedded payment form) | PCI SAQ-A compliance (simplest level). No card data touches our servers. Stripe handles 3D Secure, Apple Pay, etc. | Redirect to Stripe-hosted page (slightly less seamless UX). Mitigated by Stripe's embedded checkout components where needed. |
| **Dunning with 30-day grace** (not instant lockout) | Revenue recovery: most failed payments are transient (expired card, insufficient funds). Locking out instantly loses the customer permanently. | Risk of providing 30 days of service without payment. Mitigated by progressive degradation (read-only after 7 days). |

### H.16 Summary

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    Payment System Component Summary                       │
│                                                                          │
│  Component                  │ Role                    │ Coupling to Core │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Billing API Service        │ Tenant-facing billing   │ None (own pods,   │
│                             │ operations              │ own namespace)    │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Stripe Webhook Ingestion   │ Payment state changes   │ None (own pods)   │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Subscription Engine        │ State machine, entitle- │ Redis cache       │
│                             │ ments, dunning          │ (write-through)   │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Usage Meter                │ Extraction counting     │ Kafka consumer    │
│                             │ & overage tracking      │ (reads events)    │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Reconciliation Worker      │ Data consistency checks │ Stripe API +      │
│                             │                         │ Redis + DB        │
│  ──────────────────────────┼─────────────────────────┼─────────────────  │
│  Payment DB                 │ Billing source of truth │ ZERO (separate    │
│                             │                         │ instance)         │
└──────────────────────────────────────────────────────────────────────────┘
```

**Integration contract between payment system and core platform:**

| Interface | Direction | Mechanism | Data |
|---|---|---|---|
| Entitlement Cache | Payment → Core | Redis key per tenant | Quotas, features, rate limits |
| Usage Events | Core → Payment | Kafka topic | extraction_id, tenant_id, timestamp |
| Lifecycle Events | Payment → Core | Kafka topic | Plan changes, entitlement updates |

**Guarantees:**
- A Stripe outage does not cause a platform outage (entitlements cached).
- A platform outage does not cause billing failures (separate database, separate pods).
- Payment state is eventually consistent across Stripe, Payment DB, and Redis (convergence < 30 seconds, reconciled hourly).
- No card data ever touches platform infrastructure (Stripe Checkout handles PCI).
- Every financial event is recorded in an append-only audit log retained for 7 years.
- Tenant entitlement changes take effect within 5 seconds of payment confirmation.
- Failed payments trigger a 30-day dunning sequence with progressive degradation, not instant lockout.

---

## Appendix I: Incident Recovery & Backup Plan — The 0.1% Downtime Response

Despite all prevention layers in Appendix G, the 0.1% downtime window is real. This appendix defines what happens **during** that window: how incidents are declared, how each component is recovered, how data is protected and restored, how in-flight work is recovered without loss, how tenants are informed, and how the team learns to prevent recurrence.

---

### I.1 Incident Classification

Not every alert is an incident. Not every incident has the same response. Classification determines who responds, how fast, and which playbook is activated.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                      Incident Severity Classification                         │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  SEV-1  ·  CRITICAL  ·  "The platform is down"                          │ │
│  │                                                                         │ │
│  │  Definition: Complete or near-complete loss of service for all or a     │ │
│  │  significant fraction of tenants. User-visible, immediate contractual   │ │
│  │  SLA breach risk.                                                       │ │
│  │                                                                         │ │
│  │  Triggers:                                                              │ │
│  │  - API error rate > 5% for more than 2 consecutive minutes             │ │
│  │  - Full availability zone or full region outage                        │ │
│  │  - Database primary failure with failover not completing within 90s    │ │
│  │  - Data loss detected (confirmed or suspected)                         │ │
│  │  - Security breach with active exfiltration                            │ │
│  │                                                                         │ │
│  │  Response:                                                              │ │
│  │  Ack < 5 min · On-call IC mobilized · War room opened (Slack bridge)   │ │
│  │  External status page updated within 10 min · Customer comms within 20m│ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  SEV-2  ·  HIGH  ·  "A major feature is degraded"                       │ │
│  │                                                                         │ │
│  │  Definition: Partial service loss — specific features unavailable or    │ │
│  │  significantly degraded for a subset of tenants. SLO burn rate high     │ │
│  │  but not yet exhausting budget.                                         │ │
│  │                                                                         │ │
│  │  Triggers:                                                              │ │
│  │  - API error rate 1–5% for more than 5 minutes                        │ │
│  │  - Processing pipeline throughput degraded > 50%                       │ │
│  │  - p99 latency > 2× baseline for > 10 minutes                         │ │
│  │  - Database failover in progress                                        │ │
│  │  - Single AZ outage with capacity degradation                          │ │
│  │                                                                         │ │
│  │  Response:                                                              │ │
│  │  Ack < 15 min · On-call IC engaged · Status page updated if            │ │
│  │  customer-visible · Resolved within 2 hours                            │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  SEV-3  ·  MEDIUM  ·  "Something is wrong but service continues"        │ │
│  │                                                                         │ │
│  │  Definition: Non-critical subsystem failure with no direct user impact  │ │
│  │  or minor impact to a small set of tenants.                             │ │
│  │                                                                         │ │
│  │  Triggers:                                                              │ │
│  │  - Single pod crash loop                                                │ │
│  │  - Replica replication lag > 10 seconds                                │ │
│  │  - DLQ count above threshold for a single tenant                       │ │
│  │  - Non-critical worker pool degraded                                    │ │
│  │                                                                         │ │
│  │  Response:                                                              │ │
│  │  Ack < 1 hour · Investigated during business hours · No external comms │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  SEV-4  ·  LOW  ·  "Something to fix soon"                              │ │
│  │                                                                         │ │
│  │  Definition: Latent issue with no current user impact. Slow burn on     │ │
│  │  error budget. Performance regression below threshold.                  │ │
│  │                                                                         │ │
│  │  Response: Next business day · Ticket created · No on-call page        │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────────┘
```

### I.2 Incident Response Command Structure

Every active SEV-1 or SEV-2 incident has exactly three roles. Unclear command structure is a leading cause of slow recoveries.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                      Incident Command Structure                               │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  Incident Commander (IC)                                                │ │
│  │  - Single decision-maker. Owns the timeline.                           │ │
│  │  - Declares incident severity. Escalates if severity changes.          │ │
│  │  - Assigns responders to specific tasks. Prevents duplicated effort.   │ │
│  │  - Makes the call on risky recovery actions (e.g., regional failover). │ │
│  │  - Updates status page. Coordinates tenant communications.             │ │
│  │  - Does NOT do technical investigation (delegates it).                 │ │
│  │  Who: On-call senior engineer or engineering manager.                   │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  Technical Lead (TL)                                                    │ │
│  │  - Drives root cause investigation.                                     │ │
│  │  - Executes recovery actions approved by IC.                           │ │
│  │  - Reports findings to IC every 5 minutes ("no news" counts as news).  │ │
│  │  - Keeps a running timeline of actions taken in the war room doc.      │ │
│  │  Who: On-call engineer with deepest knowledge of affected component.   │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │  Communications Lead (CL)                                               │ │
│  │  - Owns all external messaging: status page, email, in-app banners.    │ │
│  │  - Updates stakeholders (management, sales, support) on status.        │ │
│  │  - Answers tenant support tickets during the incident.                  │ │
│  │  - Drafts post-incident communication.                                  │ │
│  │  Who: On-call support engineer or product manager.                      │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  War Room:  Dedicated Slack channel #incident-YYYY-MM-DD-SEQ                │
│             All actions, findings, and decisions logged there in real time  │
│             War room doc (Google Doc / Confluence): running timeline        │
│             Bridge call: Zoom always-on during active SEV-1                 │
└──────────────────────────────────────────────────────────────────────────────┘
```

### I.3 The First 15 Minutes — Universal Response Checklist

Regardless of incident type, the first 15 minutes follow the same sequence. Speed here determines total MTTR.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│               First 15 Minutes — Universal Response Protocol                  │
│                                                                              │
│  T+0:00  Alert fires → On-call engineer acknowledges in PagerDuty           │
│                                                                              │
│  T+0:02  Open war room: #incident-YYYY-MM-DD-01 in Slack                    │
│          Post: "IC: [name] · TL: [name] · CL: [name]"                      │
│          Post: "SEV-[N] declared — [brief description]"                      │
│                                                                              │
│  T+0:03  CL updates status page:                                            │
│          "Investigating: We are aware of an issue affecting [feature].      │
│           Our team is actively investigating."                               │
│                                                                              │
│  T+0:05  TL opens the 4 primary diagnostic dashboards simultaneously:       │
│          ┌─────────────────────────────────────────────────────────────┐   │
│          │ 1. Grafana SLO dashboard — error rate, burn rate, latency   │   │
│          │ 2. Kubernetes dashboard — pod status, restarts, events      │   │
│          │ 3. RDS dashboard — connections, replication lag, IOPS       │   │
│          │ 4. SQS/Kafka dashboard — queue depths, consumer lag         │   │
│          └─────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  T+0:07  TL answers the 3 diagnostic questions:                             │
│          ┌─────────────────────────────────────────────────────────────┐   │
│          │ Q1: What changed in the last 30 minutes?                    │   │
│          │     (recent deployments, config changes, autoscaling events)│   │
│          │                                                             │   │
│          │ Q2: What is the blast radius?                               │   │
│          │     (all tenants / subset / single tenant?)                │   │
│          │     (all features / specific endpoint?)                    │   │
│          │                                                             │   │
│          │ Q3: Which component is the proximate cause?                 │   │
│          │     (API layer / DB / cache / queue / worker / storage)    │   │
│          └─────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  T+0:10  IC makes the first recovery decision:                              │
│          Option A: Apply known fix (rollback, restart, scale up)            │
│          Option B: Escalate to component-specific playbook (Section I.4)   │
│          Option C: Declare regional failover (Section I.6)                  │
│                                                                              │
│  T+0:15  CL sends first tenant update if SEV-1 and user-visible:           │
│          "Incident update: [timestamp] — We have identified the issue      │
│           and are working on resolution. Next update in 30 minutes."        │
│                                                                              │
│  RULE: If root cause is not identified within 15 minutes,                   │
│  IC escalates to the next engineer on the on-call rotation.                 │
│  Two pairs of eyes are faster than one when stuck.                          │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.4 Component-Specific Recovery Playbooks

Each playbook is a decision tree: detect the specific failure, apply the specific fix. Playbooks are pre-approved by the IC for execution without additional approval during an active incident.

#### I.4.1 API Layer Recovery

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: API Layer Failure                                                  │
│  Symptoms: High 5xx error rate · High p99 latency · Pod crash loops          │
│                                                                              │
│  Step 1: Identify failure scope                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  kubectl get pods -n core-platform | grep -v Running                   │  │
│  │  kubectl top pods -n core-platform --sort-by=cpu                       │  │
│  │  kubectl logs -n core-platform deploy/api-service --tail=100           │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 2: Match pattern to action                                             │
│  ┌──────────────────────────┬─────────────────────────────────────────────┐  │
│  │  Pattern                  │ Recovery Action                             │  │
│  ├──────────────────────────┼─────────────────────────────────────────────┤  │
│  │  CrashLoopBackOff on      │ 1. Check logs for OOM or panic             │  │
│  │  specific pods (not all)  │ 2. If OOM: kubectl rollout undo            │  │
│  │                           │    deploy/api-service (rollback release)   │  │
│  │                           │ 3. If config: revert ConfigMap             │  │
│  │                           │ 4. Delete crashing pods (K8s replaces)     │  │
│  ├──────────────────────────┼─────────────────────────────────────────────┤  │
│  │  All pods crash-looping   │ 1. Immediately rollback deployment:        │  │
│  │  after a deployment       │    kubectl rollout undo deploy/api-service │  │
│  │                           │ 2. Verify previous RS is healthy           │  │
│  │                           │ 3. Block future deploys (error budget      │  │
│  │                           │    gate in CI)                             │  │
│  ├──────────────────────────┼─────────────────────────────────────────────┤  │
│  │  Pods healthy but high    │ 1. Check DB connection pool utilization     │  │
│  │  latency and 5xx          │ 2. Check Redis latency (entitlement cache) │  │
│  │                           │ 3. Check downstream dependency circuit     │  │
│  │                           │    breaker status                          │  │
│  │                           │ 4. Force-restart pods to clear connection  │  │
│  │                           │    leaks: kubectl rollout restart          │  │
│  ├──────────────────────────┼─────────────────────────────────────────────┤  │
│  │  HPA at max replicas,     │ 1. Identify traffic source (scraper?       │  │
│  │  still overloaded         │    DDoS? marketing event?)                │  │
│  │                           │ 2. Apply emergency WAF rule (block IP/ASN) │  │
│  │                           │ 3. Temporarily reduce per-tenant rate      │  │
│  │                           │    limits (Redis key update)               │  │
│  │                           │ 4. Manually increase HPA max replicas      │  │
│  └──────────────────────────┴─────────────────────────────────────────────┘  │
│                                                                              │
│  Recovery confirmation: Error rate < 0.5% for 3 consecutive minutes        │
│  Budget consumed: ~5–15 minutes depending on root cause                      │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.4.2 PostgreSQL Database Recovery

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: Database Failure                                                   │
│  Symptoms: Write failures · Connection timeouts · Replication lag spike      │
│                                                                              │
│  Scenario A: Primary Failure (automatic failover path)                       │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  T+0:   Write 5xx errors begin. PgBouncer connection errors appear.    │  │
│  │  T+10s: RDS detects primary unhealthy.                                 │  │
│  │  T+60s: RDS promotes Multi-AZ standby. DNS endpoint updated.          │  │
│  │  T+65s: PgBouncer reconnects. Writes resume automatically.            │  │
│  │                                                                        │  │
│  │  IC action: Monitor — do NOT intervene in the first 90 seconds.       │  │
│  │  RDS automatic failover is faster than any manual action.              │  │
│  │                                                                        │  │
│  │  If failover does NOT complete in 90 seconds:                          │  │
│  │  1. Verify RDS event log: AWS Console → RDS → Events                  │  │
│  │  2. Force failover via CLI:                                            │  │
│  │     aws rds failover-db-cluster --db-cluster-id <cluster-id>          │  │
│  │  3. If CLI fails: open AWS Support P1 case immediately                 │  │
│  │                                                                        │  │
│  │  Post-failover actions:                                                │  │
│  │  1. Verify new primary is accepting writes (health check query)        │  │
│  │  2. Verify replication lag on new replicas is < 1 second              │  │
│  │  3. Verify PgBouncer all pods reconnected                              │  │
│  │     kubectl get pods -n core-platform -l component=pgbouncer           │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario B: Table Lock / Long-Running Query                                 │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Symptom: Specific endpoints timing out, others healthy.               │  │
│  │                                                                        │  │
│  │  1. Identify blocking query:                                           │  │
│  │     SELECT pid, now()-pg_stat_activity.query_start AS duration,        │  │
│  │            query, state, wait_event                                     │  │
│  │     FROM pg_stat_activity                                               │  │
│  │     WHERE state != 'idle' AND query_start < now() - interval '30s'     │  │
│  │     ORDER BY duration DESC;                                             │  │
│  │                                                                        │  │
│  │  2. Identify who is being blocked:                                     │  │
│  │     SELECT blocked.pid, blocking.pid AS blocking_pid,                  │  │
│  │            blocked.query AS blocked_query                               │  │
│  │     FROM pg_stat_activity blocked                                       │  │
│  │     JOIN pg_stat_activity blocking                                      │  │
│  │       ON blocking.pid = ANY(pg_blocking_pids(blocked.pid));            │  │
│  │                                                                        │  │
│  │  3. If query is a runaway migration or accidental bulk update:         │  │
│  │     SELECT pg_terminate_backend(<pid>);                                │  │
│  │                                                                        │  │
│  │  4. If caused by deployment migration: rollback the migration          │  │
│  │     and re-queue as a batched background job.                          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario C: Connection Pool Exhaustion                                      │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Symptom: "too many connections" errors. PgBouncer queue growing.      │  │
│  │                                                                        │  │
│  │  1. Identify connection hogs:                                          │  │
│  │     SELECT client_addr, count(*) FROM pg_stat_activity                 │  │
│  │     GROUP BY client_addr ORDER BY count DESC;                          │  │
│  │                                                                        │  │
│  │  2. Kill idle connections older than 10 minutes:                       │  │
│  │     SELECT pg_terminate_backend(pid) FROM pg_stat_activity             │  │
│  │     WHERE state = 'idle' AND                                           │  │
│  │     query_start < now() - interval '10 min';                           │  │
│  │                                                                        │  │
│  │  3. Reduce PgBouncer pool size temporarily to shed load:               │  │
│  │     kubectl set env deploy/pgbouncer MAX_CLIENT_CONN=100               │  │
│  │                                                                        │  │
│  │  4. Scale down API pods to reduce connection demand:                   │  │
│  │     kubectl scale deploy/api-service --replicas=50                     │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Recovery confirmation: pg_stat_activity shows normal connection count.     │
│  All write endpoints returning 2xx. Replication lag < 1 second.             │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.4.3 Redis Cache Recovery

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: Redis Cache Failure                                                │
│  Symptoms: Rate limit inconsistency · Session auth failures · High DB load  │
│                                                                              │
│  Critical context: Redis failure is NOT a direct service outage.             │
│  Circuit breakers route to DB fallback. The system degrades, not dies.      │
│                                                                              │
│  Scenario A: Redis node failure (single node in cluster)                     │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  ElastiCache automatically promotes replica. No manual action needed.  │  │
│  │  Monitor: AWS ElastiCache → Events → expect "Failover from [node]"    │  │
│  │  Duration: ~15 seconds for automatic promotion.                        │  │
│  │  Impact: Rate limit counters for in-flight window may reset (some     │  │
│  │  requests bypass limit briefly). Acceptable — self-corrects in 1 min. │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario B: Full Redis cluster unreachable                                  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  System behaviour (automatic, no action needed):                       │  │
│  │  - Entitlement checks → fallback to last-known cached value + DB query │  │
│  │  - Rate limiting → fail-open (conservative limit applied from DB)      │  │
│  │  - Processing status → served directly from DB                         │  │
│  │  - Session tokens → JWT is stateless, no Redis needed for validation   │  │
│  │                                                                        │  │
│  │  Recovery steps:                                                        │  │
│  │  1. Verify ElastiCache health in AWS Console                           │  │
│  │  2. Check VPC connectivity (security group rules, NACLs)               │  │
│  │  3. If network partition: restart application pods to reset            │  │
│  │     stale connection pool                                              │  │
│  │  4. If cluster crashed: restore from snapshot (ElastiCache →          │  │
│  │     Snapshots → Restore). Takes ~5 minutes.                            │  │
│  │                                                                        │  │
│  │  Post-recovery:                                                         │  │
│  │  - Re-warm entitlement cache: run cache-warmer job that reads all      │  │
│  │    active subscriptions and re-populates entitlement keys              │  │
│  │  - Rate limit counters start fresh (some tenants may briefly exceed    │  │
│  │    per-minute limit; acceptable — window is 60 seconds)               │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.4.4 Message Queue Recovery (SQS / Kafka)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: Message Queue Failure                                              │
│  Symptoms: Documents stuck in PENDING · Pipeline throughput = 0              │
│            Queue depth growing without consumers processing                  │
│                                                                              │
│  Critical context: The queue buffers work. If the queue is down, no new      │
│  documents are processed, but NO DOCUMENTS ARE LOST — uploads complete to   │
│  S3, and the S3 event notification can replay the trigger.                  │
│                                                                              │
│  Scenario A: SQS message consumption stalled (consumers stopped polling)    │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  1. Verify consumer pods are running and healthy:                      │  │
│  │     kubectl get pods -n core-platform -l component=validation-worker   │  │
│  │                                                                        │  │
│  │  2. Check KEDA ScaledObject status:                                    │  │
│  │     kubectl describe scaledobject validation-scaler -n core-platform   │  │
│  │                                                                        │  │
│  │  3. If pods running but not consuming: check IAM permissions for      │  │
│  │     SQS access (SQS:ReceiveMessage, SQS:DeleteMessage)                 │  │
│  │                                                                        │  │
│  │  4. Manually restart worker deployment to clear stale connections:     │  │
│  │     kubectl rollout restart deploy/validation-worker -n core-platform  │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario B: SQS queue depth spike + consumers at max (extreme burst)       │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  1. Temporarily increase KEDA max replicas beyond normal ceiling:      │  │
│  │     kubectl patch scaledobject validation-scaler -n core-platform      │  │
│  │     --type merge -p '{"spec":{"maxReplicaCount":200}}'                 │  │
│  │                                                                        │  │
│  │  2. Activate upload throttling (return 429 for new uploads):           │  │
│  │     kubectl set env deploy/api-service QUEUE_BACKPRESSURE_MODE=true    │  │
│  │                                                                        │  │
│  │  3. Monitor queue depth. When depth < 10K: disable throttling          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario C: Kafka broker failure (if using Kafka instead of SQS)           │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Kafka clusters are self-healing with 3-broker configuration.          │  │
│  │  A single broker failure: partition leaders re-elect automatically     │  │
│  │  (~10-30 seconds). No manual action needed.                            │  │
│  │                                                                        │  │
│  │  If majority of brokers fail (2 of 3):                                 │  │
│  │  1. Verify Kafka pod status in K8s:                                    │  │
│  │     kubectl get pods -n kafka -l app=kafka                             │  │
│  │  2. Describe failed pods for root cause:                               │  │
│  │     kubectl describe pod <kafka-pod> -n kafka                          │  │
│  │  3. If storage failure: replace PVC and restart broker pod             │  │
│  │  4. Messages buffered in outbox table (PostgreSQL) during outage —     │  │
│  │     outbox relay drains backlog automatically on Kafka recovery        │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Recovery confirmation: KEDA reports consumer lag approaching zero.         │
│  Document statuses transitioning from PENDING → VALIDATING in DB.          │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.4.5 Processing Worker Recovery (Validation / ML / Extraction)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: Processing Worker Failure                                          │
│  Symptoms: Documents stuck in VALIDATING/ML_PROCESSING/EXTRACTING           │
│            DLQ messages accumulating · Webhooks not firing                   │
│                                                                              │
│  Key property: Workers are STATELESS. They consume from queue, process,     │
│  write to DB/S3, and return. Any worker crash is recovered automatically    │
│  by SQS visibility timeout returning the message to the queue.              │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Step 1: Confirm worker health                                         │  │
│  │  kubectl get pods -n core-platform -l component=ml-worker              │  │
│  │  kubectl logs -n core-platform -l component=ml-worker --tail=50        │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Step 2: Identify failure type                                         │  │
│  │                                                                        │  │
│  │  Crash loop on all workers:                                            │  │
│  │  → Likely a bad deployment. Rollback:                                  │  │
│  │    kubectl rollout undo deploy/ml-worker                               │  │
│  │                                                                        │  │
│  │  Crash loop on some workers (specific documents):                      │  │
│  │  → Poison message. Check DLQ:                                          │  │
│  │    aws sqs get-queue-attributes --queue-url <DLQ-URL>                  │  │
│  │    --attribute-names ApproximateNumberOfMessages                       │  │
│  │  → Mark affected documents FAILED in DB, notify tenants via webhook    │  │
│  │                                                                        │  │
│  │  Workers healthy but GPU OOM:                                          │  │
│  │  → Reduce batch size in ML worker config                               │  │
│  │  → Scale out to more GPU nodes (fewer docs per GPU)                    │  │
│  │                                                                        │  │
│  │  Workers healthy but GPU nodes not available (spot interruption):      │  │
│  │  → KEDA will provision new spot nodes (auto, ~90s for model load)      │  │
│  │  → If spot market unavailable: switch node pool to on-demand:          │  │
│  │    kubectl label nodepool ml-gpu-pool instance-type=on-demand          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  DLQ Recovery (documents in dead-letter queue):                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  DLQ messages = permanently failed processing attempts.                │  │
│  │  Each DLQ message means a document is stuck.                           │  │
│  │                                                                        │  │
│  │  Option A: Move back to main queue after fix deployed:                 │  │
│  │    aws sqs start-message-move-task                                     │  │
│  │    --source-arn <DLQ-ARN>                                              │  │
│  │    --destination-arn <main-queue-ARN>                                  │  │
│  │    (SQS redrive feature — re-processes DLQ messages in main queue)    │  │
│  │                                                                        │  │
│  │  Option B: Mark documents as FAILED if fix not feasible:               │  │
│  │    UPDATE documents SET status='failed', status_detail='...'           │  │
│  │    WHERE id IN (<doc_ids_from_DLQ>);                                   │  │
│  │    Then emit failure webhooks for affected tenants.                    │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.4.6 Object Storage (S3) Recovery

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PLAYBOOK: Object Storage (S3) Degradation                                   │
│  Symptoms: Upload failures · Download timeouts · Presigned URL errors       │
│                                                                              │
│  S3 has 99.99% availability SLA and is rarely the root cause. Most          │
│  symptoms are IAM permission errors or VPC endpoint issues.                 │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Step 1: Distinguish S3 error from VPC/IAM error                       │  │
│  │  Check AWS Service Health Dashboard for S3 in us-east-1:               │  │
│  │  https://health.aws.amazon.com/health/status                            │  │
│  │                                                                        │  │
│  │  If S3 is healthy: the problem is local (VPC endpoint, IAM, DNS)       │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  VPC Gateway Endpoint failure (most common S3 connectivity issue):     │  │
│  │  1. Verify endpoint status:                                            │  │
│  │     aws ec2 describe-vpc-endpoints --filters                           │  │
│  │     "Name=service-name,Values=com.amazonaws.us-east-1.s3"             │  │
│  │  2. If endpoint state != available: update route table association     │  │
│  │     to re-attach the endpoint                                          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Genuine S3 regional degradation (rare):                               │  │
│  │  1. Activate read traffic from DR region S3 bucket (cross-region       │  │
│  │     replicated). Update presigned URL generator to use DR bucket.     │  │
│  │  2. Pause new uploads (return 503 with Retry-After: 300)               │  │
│  │  3. Processing pipeline: pause (documents can't be read from S3)       │  │
│  │  4. Monitor AWS Service Health for S3 restoration                      │  │
│  │  5. On restoration: drain paused upload queue, resume pipeline         │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.5 Data Backup Inventory & Restore Procedures

Every data store has a specific backup mechanism with a specific restore procedure. This section is the authoritative reference for data recovery.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                      Complete Backup Inventory                                │
│                                                                              │
│  Data Store          │ Backup Method      │ Frequency │ Retention │ RPO     │
│  ────────────────────┼────────────────────┼───────────┼───────────┼──────── │
│  PostgreSQL (core)   │ RDS automated +    │ Cont. WAL │ 35 days   │ < 5 min │
│                      │ PITR               │ + daily   │           │         │
│  PostgreSQL (payment)│ RDS automated +    │ Cont. WAL │ 35 days   │ < 5 min │
│                      │ PITR               │ + daily   │           │         │
│  S3 (documents)      │ S3 versioning +    │ Continuous│ 90 days   │ ~ 0     │
│                      │ CRR to us-west-2   │           │ versions  │         │
│  S3 (archives)       │ S3 Object Lock     │ Continuous│ Per policy│ ~ 0     │
│                      │ + Glacier Deep     │           │           │         │
│  Redis               │ ElastiCache daily  │ Daily     │ 7 days    │ < 24h   │
│                      │ snapshot           │           │           │         │
│  Elasticsearch       │ ES automated       │ Daily     │ 7 days    │ < 24h   │
│                      │ snapshot to S3     │           │           │         │
│  Kafka               │ Topic replication  │ Continuous│ 7 days    │ Seconds │
│                      │ (3× across AZs)    │           │ retention │         │
│  Terraform state     │ S3 + DynamoDB lock │ Every     │ Versioned │ ~ 0     │
│                      │                    │ apply     │           │         │
│  K8s etcd            │ EKS managed backup │ Continuous│ AWS-managed│ < 1h   │
│  Secrets Manager     │ AWS-managed HA     │ Continuous│ Versioned │ ~ 0     │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.5.1 PostgreSQL Point-in-Time Restore

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PROCEDURE: PostgreSQL Point-in-Time Recovery (PITR)                         │
│  Use when: Data corruption detected · Accidental deletion · Bad migration   │
│                                                                              │
│  Step 1: Identify the recovery target time                                  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Find the exact timestamp just BEFORE the bad event:                   │  │
│  │  - Audit log: SELECT timestamp FROM audit_log                          │  │
│  │    WHERE action = 'the_bad_action' ORDER BY timestamp DESC LIMIT 1;    │  │
│  │  - Recovery time = bad_event_timestamp - 1 second                      │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 2: Restore to a new RDS instance (do NOT overwrite production)        │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  aws rds restore-db-instance-to-point-in-time                          │  │
│  │    --source-db-instance-identifier prod-postgresql                      │  │
│  │    --target-db-instance-identifier prod-postgresql-restore              │  │
│  │    --restore-time 2026-02-26T10:30:00Z                                  │  │
│  │    --db-instance-class db.r6g.4xlarge                                   │  │
│  │    --multi-az                                                            │  │
│  │                                                                        │  │
│  │  Wait: ~15–30 minutes for restore to complete                          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 3: Validate the restored instance                                      │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  - Connect to restored instance (read-only)                            │  │
│  │  - Verify the bad data is gone / good data is present                  │  │
│  │  - Count key tables: documents, extractions, tenants                   │  │
│  │  - Spot-check 3–5 recently affected tenants' data                      │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 4: Choose recovery strategy                                            │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Option A: Full cutover (complete data loss in interval)               │  │
│  │  - If bad event corrupted many rows across many tables                 │  │
│  │  - Route all traffic to restored instance                               │  │
│  │  - Data written between restore point and now is LOST (inform tenants) │  │
│  │  - RPO: depends on gap between restore time and now                    │  │
│  │                                                                        │  │
│  │  Option B: Surgical repair (preferred for limited corruption)          │  │
│  │  - Keep production instance running                                    │  │
│  │  - Query restored instance for specific corrupted rows                 │  │
│  │  - Copy those rows back to production via INSERT ON CONFLICT           │  │
│  │  - No overall data loss: only corrupted rows are restored              │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 5: Post-restore cleanup                                               │  │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  - Delete the restored instance when no longer needed                  │  │
│  │    (it costs as much as a production instance)                         │  │
│  │  - Write audit record: data_recovery.pitr_executed                     │  │
│  │  - Trigger post-incident review (I.9)                                  │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.5.2 S3 Object Recovery

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  PROCEDURE: S3 Object Recovery                                                │
│                                                                              │
│  Scenario A: Accidental object deletion (versioning enabled)                 │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  List all versions of the deleted object:                              │  │
│  │  aws s3api list-object-versions --bucket <bucket> --prefix <key>       │  │
│  │                                                                        │  │
│  │  Remove the delete marker to restore the latest version:               │  │
│  │  aws s3api delete-object --bucket <bucket> --key <key>                 │  │
│  │    --version-id <delete-marker-version-id>                             │  │
│  │                                                                        │  │
│  │  Verify: aws s3 head-object --bucket <bucket> --key <key>              │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Scenario B: Entire prefix accidentally deleted                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Restore from CRR (Cross-Region Replica in us-west-2):                 │  │
│  │  aws s3 sync s3://dr-bucket/<prefix> s3://primary-bucket/<prefix>      │  │
│  │    --source-region us-west-2 --region us-east-1                        │  │
│  │                                                                        │  │
│  │  If CRR replica also missing: check S3 Glacier for archived versions   │  │
│  │  aws s3api restore-object --bucket <bucket> --key <key>                │  │
│  │    --restore-request Days=7,GlacierJobParameters={Tier=Expedited}      │  │
│  │  (Expedited restore from Glacier: 1–5 minutes)                        │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.6 Regional Failover Runbook

Regional failover is the highest-impact recovery action. It moves ALL traffic from the primary region (us-east-1) to the DR region (us-west-2). It is a one-way operation during an incident — failback is a separate, planned procedure.

**Trigger criteria for regional failover (IC decision):**
- Complete primary region unavailability for > 5 minutes with no ETA from AWS
- Primary region database unrecoverable with data integrity intact
- Network partition isolating the entire primary region

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    FAILOVER RUNBOOK: Primary → DR Region                      │
│                                                                              │
│  PRE-CONDITION: IC has approved failover. TL executes.                       │
│  Estimated execution time: 10–15 minutes                                     │
│  Error budget consumed: ~10 minutes (11.4% of monthly budget)               │
│                                                                              │
│  ── PHASE 1: Prepare DR Region (T+0 to T+5 min) ────────────────────────── │
│                                                                              │
│  1.1  Verify DR region status (must be healthy before cutover):             │
│       aws cloudwatch get-metric-statistics --region us-west-2 \             │
│         --namespace AWS/EKS --metric-name node_status ...                   │
│                                                                              │
│  1.2  Promote DR PostgreSQL replica to standalone primary:                  │
│       aws rds promote-read-replica \                                        │
│         --db-instance-identifier prod-postgresql-dr \                       │
│         --region us-west-2                                                  │
│       Wait for: DB status = available (~3–5 minutes)                        │
│       Verify: SELECT 1 from new primary (us-west-2 endpoint)                │
│                                                                              │
│  1.3  Scale DR K8s cluster to full capacity:                                │
│       kubectl --context dr-cluster scale deploy/api-service \               │
│         --replicas=60 -n core-platform                                      │
│       kubectl --context dr-cluster scale deploy/validation-worker \         │
│         --replicas=20 -n core-platform                                      │
│       kubectl --context dr-cluster scale deploy/ml-worker \                 │
│         --replicas=10 -n core-platform                                      │
│       # ML workers need ~90s for model loading                              │
│                                                                              │
│  1.4  Verify DR API pods pass readiness checks:                             │
│       kubectl --context dr-cluster get pods -n core-platform \              │
│         -l component=api-service | grep Running                             │
│       # Wait until at least 30 pods Running                                 │
│                                                                              │
│  ── PHASE 2: Cut Traffic (T+5 to T+7 min) ─────────────────────────────── │
│                                                                              │
│  2.1  Update Route 53 health check to point to DR load balancer:           │
│       aws route53 change-resource-record-sets \                             │
│         --hosted-zone-id <ZONE-ID> \                                        │
│         --change-batch file://r53-failover-to-dr.json                       │
│       # r53-failover-to-dr.json: pre-built file in ops-runbooks repo        │
│                                                                              │
│  2.2  Verify DNS propagation (TTL is 30s, check from external):             │
│       dig api.platform.com +short                                           │
│       # Should return DR region ALB IP within 60 seconds                    │
│                                                                              │
│  2.3  Update status page: "Service restored. Operating from backup region." │
│                                                                              │
│  ── PHASE 3: Validate DR Region (T+7 to T+12 min) ────────────────────── │
│                                                                              │
│  3.1  Run smoke test suite against DR endpoints:                            │
│       ./ops/smoke-test.sh --region us-west-2                                │
│       # Tests: auth, upload initiation, status check, results retrieval    │
│                                                                              │
│  3.2  Verify document processing is flowing:                                │
│       Watch: documents transitioning PENDING → VALIDATING in DR DB          │
│       Watch: SQS queue depth in us-west-2 decreasing                       │
│                                                                              │
│  3.3  Confirm webhook deliveries resuming:                                  │
│       SELECT count(*) FROM webhook_deliveries                               │
│       WHERE status='pending' AND created_at > now()-interval '5 min';       │
│       -- Should be > 0 and decreasing                                       │
│                                                                              │
│  ── PHASE 4: Notify (T+10 to T+15 min) ────────────────────────────────── │
│                                                                              │
│  4.1  CL sends tenant notification email (template: ops/templates/          │
│       incident-resolved.md)                                                 │
│  4.2  Update status page: "Resolved. All services operational."             │
│  4.3  Internal Slack: post summary in #incident channel                     │
│                                                                              │
│  ── POST-FAILOVER: DR Region Operating Mode ────────────────────────────── │
│                                                                              │
│  While on DR region, the following are degraded:                            │
│  - S3 CRR writes go primary → DR (not DR → primary), so new uploads        │
│    are NOT replicated back automatically while on DR                        │
│  - If primary is truly gone, DR PostgreSQL has no replica                  │
│  - Do NOT deploy new code during failover mode                              │
│  - Plan failback within 24h if primary region recovers                      │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.6.1 Failback Runbook (DR → Primary Region)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                FAILBACK RUNBOOK: DR Region → Primary Region                   │
│                                                                              │
│  PRE-CONDITION: Primary region healthy. IC approves planned maintenance      │
│  window. Failback is PLANNED, not emergency. Minimum 2-hour window.          │
│                                                                              │
│  Step 1: Rebuild primary region infrastructure                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  terraform apply -target=aws_rds_cluster.primary \                     │  │
│  │    -target=aws_eks_cluster.primary                                      │  │
│  │  # Terraform recreates primary region stack from IaC                   │  │
│  │  # Takes ~20 minutes for full provisioning                              │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 2: Re-establish replication (DR → new primary direction)              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Create read replica of DR database in us-east-1:                      │  │
│  │  aws rds create-db-instance-read-replica \                             │  │
│  │    --db-instance-identifier prod-postgresql \                          │  │
│    --source-db-instance-identifier prod-postgresql-dr \                   │  │
│  │    --region us-east-1                                                   │  │
│  │  Wait for replica to be fully caught up (replication lag = 0)          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 3: Sync S3 data written during DR period back to primary              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  aws s3 sync s3://dr-bucket/ s3://primary-bucket/ \                    │  │
│  │    --source-region us-west-2 --region us-east-1                        │  │
│  │  Verify: object counts match between buckets                           │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 4: Promote primary replica, demote DR                                 │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  - Pause writes in DR region (maintenance mode: API returns 503)       │  │
│  │  - Wait for replica lag = 0 on us-east-1 replica                       │  │
│  │  - Promote us-east-1 replica to primary                                │  │
│  │  - Switch Route 53 back to primary region load balancer                │  │
│  │  - Remove maintenance mode                                             │  │
│  │  Downtime window: ~30–60 seconds (Route 53 TTL + DNS propagation)      │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Step 5: Demote DR to read replica of primary                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Re-establish DR as warm standby (replication in normal direction)      │  │
│  │  DR K8s: scale down back to reduced capacity                           │  │
│  │  Verify: S3 CRR re-established primary → DR                           │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.7 In-Flight Work Recovery

When the system goes down, three categories of work are in progress that must be recovered without loss.

#### I.7.1 In-Flight Uploads (Multipart, Incomplete)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  IN-FLIGHT UPLOAD RECOVERY                                                    │
│                                                                              │
│  State: Tenant was mid-upload (multipart, parts 0–11 uploaded, 12–19 not)  │
│                                                                              │
│  What survives a platform outage:                                            │
│  - Parts already uploaded to S3: SAFE (S3 durability 99.999999999%)        │
│  - S3 multipart upload ID: persisted in uploads table in DB                 │
│  - Completed part ETags: stored in the client SDK local state               │
│                                                                              │
│  Recovery path (automatic — client SDK handles this):                       │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  1. Platform recovers. Client SDK retries the upload.                  │  │
│  │  2. SDK calls GET /uploads/{upload_id}/status                          │  │
│  │  3. API queries S3 ListParts for the multipart upload ID               │  │
│  │  4. Returns {completed_parts: [0..11], remaining: [12..19]}           │  │
│  │  5. SDK resumes from part 12. No re-upload of parts 0–11.             │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Operator action: NONE required. SDK resume is automatic.                   │
│                                                                              │
│  Edge case: Upload started but no parts uploaded yet                         │
│  → Presigned URLs in the uploads table are still valid for 6 hours          │
│  → Client retries the entire upload normally                                 │
│                                                                              │
│  Edge case: Upload started on pre-failover DB, failover occurred            │
│  → upload_id exists in DR DB (was replicated before failover)               │
│  → S3 multipart upload exists in same S3 bucket (CRR or same bucket)       │
│  → Resume works normally                                                    │
│                                                                              │
│  Cleanup: Abandoned multipart uploads (no completion within 24h):           │
│  → S3 lifecycle rule: abort incomplete multiparts after 24 hours            │
│  → Upload record status set to 'expired' by cleanup job                    │
│  → Tenant receives notification to retry                                    │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.7.2 In-Flight Pipeline Documents

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  IN-FLIGHT PIPELINE DOCUMENT RECOVERY                                         │
│                                                                              │
│  Document states at time of outage and their recovery:                       │
│                                                                              │
│  ┌──────────────┬───────────────────────────────────────────────────────┐   │
│  │  State        │  Recovery Mechanism                                   │   │
│  ├──────────────┼───────────────────────────────────────────────────────┤   │
│  │  PENDING      │  Message in SQS. SQS retains messages 4 days.        │   │
│  │               │  When workers recover, message is consumed normally.  │   │
│  │               │  Zero data loss. Zero operator action.                │   │
│  ├──────────────┼───────────────────────────────────────────────────────┤   │
│  │  VALIDATING   │  Worker had message in-flight. Visibility timeout     │   │
│  │               │  expires (5× expected processing time). Message       │   │
│  │               │  returns to queue. New worker picks it up.            │   │
│  │               │  Processing is idempotent — re-running is safe.       │   │
│  ├──────────────┼───────────────────────────────────────────────────────┤   │
│  │  ML_PROCESSING│  Temporal/Step Functions workflow records last        │   │
│  │               │  completed checkpoint. On resume, workflow continues  │   │
│  │               │  from next stage, not from scratch. ML outputs        │   │
│  │               │  already in S3 are reused (not re-computed).          │   │
│  ├──────────────┼───────────────────────────────────────────────────────┤   │
│  │  EXTRACTING   │  Same as ML_PROCESSING. Extraction worker re-runs     │   │
│  │               │  from ML outputs already in S3. DB writes are         │   │
│  │               │  upserts — idempotent.                                │   │
│  └──────────────┴───────────────────────────────────────────────────────┘   │
│                                                                              │
│  Operator action after recovery:                                             │
│  1. Check for documents stuck in terminal transition states > 1 hour:      │
│     SELECT id, status, updated_at FROM documents                            │
│     WHERE status IN ('validating','ml_processing','extracting')             │
│     AND updated_at < now() - interval '1 hour';                             │
│                                                                              │
│  2. For each stuck document, re-queue by updating status to PENDING         │
│     and publishing the document_id to the validation SQS queue:             │
│     UPDATE documents SET status='pending' WHERE id IN (...);                │
│     aws sqs send-message --queue-url <QUEUE> --message-body '{"id":"..."}'  │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.7.3 In-Flight Webhook Deliveries

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  IN-FLIGHT WEBHOOK DELIVERY RECOVERY                                          │
│                                                                              │
│  During an outage, webhooks may not be delivered. The delivery system        │
│  has built-in recovery:                                                      │
│                                                                              │
│  Automatic recovery (no operator action):                                    │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  - All pending/retrying webhooks remain in webhook_deliveries table    │  │
│  │  - next_retry_at is set for each                                       │  │
│  │  - When dispatcher pods recover, they poll for due retries             │  │
│  │  - Retry schedule resumes from where it left off                       │  │
│  │  - Idempotency keys prevent duplicate delivery on retry                │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  Operator verification after outage:                                         │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Check for webhooks delayed beyond normal retry window:                │  │
│  │  SELECT count(*), min(created_at), max(next_retry_at)                  │  │
│  │  FROM webhook_deliveries                                                │  │
│  │  WHERE status = 'pending'                                               │  │
│  │  AND created_at < now() - interval '2 hours';                          │  │
│  │                                                                        │  │
│  │  If delayed webhooks exist:                                             │  │
│  │  - Update next_retry_at to now() + interval '1 minute' to re-trigger  │  │
│  │  - Monitor dispatcher pod logs for delivery attempts                   │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.8 Incident Communication Protocol

Tenants notice outages. The communication response is as important as the technical recovery. Silence during an outage is the fastest way to lose customer trust.

#### I.8.1 Communication Timeline

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                      Communication Timeline for SEV-1 Incident                │
│                                                                              │
│  T+0:00   Alert fires                                                        │
│                                                                              │
│  T+0:03   Status page updated (mandatory, before root cause known):         │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Status: Investigating                                                  │  │
│  │  Title: "Document processing delays"                                    │  │
│  │  Body: "We are aware of an issue affecting [feature description].       │  │
│  │  Our engineering team is actively investigating. We will provide        │  │
│  │  an update within 15 minutes."                                          │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  T+0:15   First update (whether resolved or not):                           │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Status: Identified                                                     │  │
│  │  Body: "We have identified the root cause as [general description,      │  │
│  │  NOT detailed internal info]. We are implementing a fix. Next          │  │
│  │  update in 15 minutes or when resolved."                                │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  T+every 15 min   Regular updates until resolved:                           │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  "Update [N]: Recovery is in progress. [Services X and Y] are          │  │
│  │  restored. [Service Z] is still being worked on. We expect full        │  │
│  │  resolution within [timeframe]."                                        │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  T+resolved   Resolution notice:                                            │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Status: Resolved                                                       │  │
│  │  Body: "This incident has been resolved. All services are operating     │  │
│  │  normally as of [timestamp]. The incident lasted [N] minutes.          │  │
│  │  We are conducting a full post-incident review and will publish         │  │
│  │  a detailed summary within 72 hours."                                   │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  T+72 hours   Post-incident summary published on status page (I.9.4)       │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.8.2 Communication Channels by Severity

| Severity | Status Page | In-App Banner | Email to Tenants | Slack/Teams | Support Proactive |
|---|---|---|---|---|---|
| SEV-1 | Yes (T+3 min) | Yes (T+10 min) | Yes (T+20 min, if > 15 min duration) | Yes (CL posts) | Yes (reach out to enterprise) |
| SEV-2 | Yes (T+10 min) | If user-visible | No (unless > 30 min duration) | Yes | Enterprise only |
| SEV-3 | No | No | No | Internal only | No |
| SEV-4 | No | No | No | Internal only | No |

#### I.8.3 What NOT to Say (Communication Anti-Patterns)

| Avoid | Reason | Say Instead |
|---|---|---|
| "Our database crashed" | Exposes internal architecture; creates security concern | "We are experiencing issues with our data access layer" |
| "We don't know what happened" | Sounds incompetent | "We are actively investigating the root cause" |
| "This was caused by a partner outage" | Sounds like blame-shifting | "We are experiencing issues with a component in our infrastructure" |
| "This won't happen again" | Impossible to guarantee | "We are taking steps to prevent recurrence, which we will detail in our post-incident review" |
| Silence for > 15 minutes | Tenants assume the worst | Post the update even if it's "still investigating" |

#### I.8.4 SLA Credit Policy

For Enterprise tenants with contractual SLAs, availability incidents may trigger credit obligations.

| Actual Availability (monthly) | Credit |
|---|---|
| 99.0% – 99.9% | 10% of monthly fee |
| 95.0% – 99.0% | 25% of monthly fee |
| < 95.0% | 50% of monthly fee |

Credits are calculated automatically at month-end from the status page incident log and applied to the next invoice. Tenants do not need to request them.

---

### I.9 Post-Incident Review Process

Every SEV-1 and SEV-2 incident triggers a post-incident review (PIR). The purpose is to learn and prevent recurrence — not to assign blame.

#### I.9.1 Post-Incident Review Timeline

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                      Post-Incident Review Timeline                            │
│                                                                              │
│  T+0       Incident resolved. IC declares "all clear" in war room.          │
│                                                                              │
│  T+24h     Incident record created in tracking system:                      │
│            - Timeline of events (extracted from war room log)               │
│            - Preliminary root cause                                          │
│            - Blast radius (tenants affected, duration)                      │
│            - Error budget consumed                                           │
│                                                                              │
│  T+48h     PIR meeting (mandatory attendees: IC, TL, CL, Engineering Lead)  │
│            Agenda:                                                          │
│            1. Walk the timeline (15 min)                                    │
│            2. Identify root cause and contributing factors (20 min)         │
│            3. Identify detection gaps (10 min)                              │
│            4. Define action items — 5 WHYs technique (15 min)               │
│                                                                              │
│  T+72h     Post-incident summary published on status page (public)          │
│                                                                              │
│  T+2 weeks Action items reviewed in engineering planning:                   │
│            All P0 items completed or blocked with explanation.              │
│                                                                              │
│  T+1 month PIR follow-up: verify action items completed and effective.      │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### I.9.2 The 5 Whys — Root Cause Analysis Template

The 5 Whys technique traces the root cause through contributing layers. It is the mandatory analysis format for every PIR.

```
Example: SEV-1 on 2026-02-26 — API 100% down for 8 minutes

Why 1: Why were all API pods in CrashLoopBackOff?
        → The new deployment introduced a null pointer exception on startup.

Why 2: Why did the null pointer exception reach production?
        → The canary health gate passed because the exception only triggers
          on specific request patterns not covered by the 5-minute gate window.

Why 3: Why was the test coverage insufficient for startup exceptions?
        → The unit tests mocked the configuration loader that was the null source.

Why 4: Why was the configuration loader mocked?
        → Convention in this service was to mock all external dependencies
          in unit tests, including internal configuration.

Why 5: Why wasn't this caught in the integration test environment?
        → The integration test environment uses a different configuration
          provider that initializes differently from production.

Root cause: Configuration environment parity gap between integration and production.

Action items:
  P0: Add startup smoke test that boots the API with production-equivalent config
      in CI before any deployment — DRI: [engineer], due: [2 weeks]
  P1: Add pre-production integration stage that uses production config values
      (with secrets replaced by safe equivalents) — DRI: [engineer], due: [4 weeks]
  P2: Review all other services for the same mocking convention — DRI: [team]
```

#### I.9.3 Action Item Classification

| Priority | Definition | Completion SLA |
|---|---|---|
| **P0** | If not fixed, the same incident will happen again with high probability | 2 weeks |
| **P1** | Reduces probability or impact of similar incidents | 4 weeks |
| **P2** | Improves detection, recovery speed, or operational hygiene | Next quarterly planning cycle |
| **P3** | Nice to have. Will not prevent recurrence. | Backlog |

P0 items block new feature work from the affected team until completed. P0 items older than 2 weeks require VP Engineering escalation.

#### I.9.4 Public Post-Incident Summary Template

Published on the status page within 72 hours of resolution.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  POST-INCIDENT SUMMARY — [Date] — [Title]                                    │
│                                                                              │
│  Summary                                                                     │
│  Between [start time] and [end time] UTC, [brief description of impact].    │
│  The incident lasted [N] minutes.                                            │
│                                                                              │
│  Impact                                                                      │
│  - [Feature X] was unavailable for [N] minutes                              │
│  - [Feature Y] experienced elevated error rates of [N]%                     │
│  - [N]% of active users were affected                                       │
│                                                                              │
│  Timeline (UTC)                                                              │
│  [HH:MM] — First alert fired                                                │
│  [HH:MM] — Incident declared SEV-[N]                                        │
│  [HH:MM] — Root cause identified                                            │
│  [HH:MM] — Fix deployed / failover executed                                 │
│  [HH:MM] — Service fully restored                                           │
│                                                                              │
│  Root Cause                                                                  │
│  [Plain-language description. No internal jargon. No blame to individuals.  │
│   Focus on the system failure, not the person who made the change.]          │
│                                                                              │
│  What We're Doing to Prevent Recurrence                                      │
│  1. [Action item 1 — what, by when]                                         │
│  2. [Action item 2 — what, by when]                                         │
│  3. [Action item 3 — what, by when]                                         │
│                                                                              │
│  We apologize for the disruption. If you have questions, contact             │
│  support@platform.com or your dedicated account manager.                     │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

### I.10 Recovery Validation Checklist

Before declaring an incident resolved and closing the war room:

**Service Validation**
- [ ] API error rate < 0.1% for 5 consecutive minutes
- [ ] p99 latency within 20% of baseline for 5 consecutive minutes
- [ ] All K8s pods in Running state (no CrashLoopBackOff, no Pending)
- [ ] Database: writes succeeding, replication lag < 1 second
- [ ] Redis: cluster healthy, entitlement cache hit rate > 95%
- [ ] Queue: all consumers polling, queue depth decreasing or stable
- [ ] Smoke test suite passes end-to-end (upload → process → webhook)

**Data Validation**
- [ ] No documents permanently lost (stuck docs re-queued)
- [ ] In-flight uploads: all multipart uploads either completed or resumable
- [ ] Webhook backlog: all delayed webhooks have next_retry_at set
- [ ] If PITR was used: data integrity verification query run and passed
- [ ] If failover occurred: S3 sync verified, no object count discrepancy

**Communication Validation**
- [ ] Status page shows "Resolved" with correct end timestamp
- [ ] All scheduled updates have been sent
- [ ] Enterprise tenants personally contacted (by account manager or CL)
- [ ] Internal Slack post-mortem notice sent

**Process**
- [ ] War room doc timeline is complete and exported to PIR system
- [ ] Incident record created in tracking system with severity, duration, impact
- [ ] PIR meeting scheduled within 48 hours
- [ ] Error budget dashboard reflects consumed budget (Grafana auto-updates)

---

### I.11 Summary

```
┌──────────────────────────────────────────────────────────────────────────────┐
│           Recovery & Backup Plan — The Complete 0.1% Response                 │
│                                                                              │
│  When an incident occurs, six tracks run in parallel:                        │
│                                                                              │
│  Track 1: DETECT                 Track 2: COMMAND                           │
│  Automated alerts fire           IC declared within 5 minutes               │
│  SLO burn rate quantifies impact War room opened, roles assigned            │
│  4 dashboards opened in < 2 min  Recovery strategy selected                 │
│                                                                              │
│  Track 3: RECOVER                Track 4: PROTECT                           │
│  Component playbook executed     In-flight uploads: resume-safe             │
│  DB: auto-failover (60s)         Pipeline: queue retains, idempotent        │
│  Workers: queue redelivers       Webhooks: retry schedule survives          │
│  Cache: fail-open fallbacks      Data: PITR within 5 min RPO               │
│  Storage: S3 CRR replica         Regional: DR ready in < 10 min            │
│                                                                              │
│  Track 5: COMMUNICATE            Track 6: LEARN                             │
│  Status page T+3 min             PIR meeting T+48h                          │
│  15-min update cadence           5 Whys root cause analysis                 │
│  Resolution T+0                  Action items P0 within 2 weeks             │
│  PIR published T+72h             Monthly retrospective on PIR items         │
│  SLA credits auto-applied        Chaos test added to prevent recurrence     │
│                                                                              │
│  Recovery time targets:                                                      │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  Component failure (pod, AZ, cache):   < 5 minutes                  │    │
│  │  Database primary failover:            < 2 minutes (automatic)      │    │
│  │  Full service recovery (most cases):   < 15 minutes                 │    │
│  │  Regional failover (worst case):       < 15 minutes                 │    │
│  │  Data recovery via PITR:               < 45 minutes                 │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
│  The 0.1% window (43.8 min/month) is not a failure —                        │
│  it is a budget. Spending it wisely means:                                   │
│  · Any single incident consumes < 15 min (one per month stays within SLA)  │
│  · No data is permanently lost (queue buffering + PITR + S3 versioning)    │
│  · Every incident makes the system stronger (PIR → action items)           │
└──────────────────────────────────────────────────────────────────────────────┘
```
