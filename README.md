# MongoDB to PostgreSQL CDC Pipeline

High-performance Change Data Capture (CDC) system that syncs data from MongoDB to PostgreSQL in real-time using Redis Streams for decoupling and horizontal scalability.

## Architecture

```
┌─────────────┐    ┌──────────┐    ┌──────────────┐    ┌────────────┐
│   Writer    │───▶│ MongoDB  │───▶│   Listener   │───▶│   Redis    │
│  (API:3000) │    │  (27017) │    │ (ChangeStream)│    │  Streams   │
└─────────────┘    └──────────┘    └──────────────┘    └────────────┘
                                                               │
                                                               ▼
┌─────────────┐    ┌──────────┐    ┌──────────────┐    ┌────────────┐
│     k6      │    │PostgreSQL│◀───│  Worker(s)   │◀───│   Redis    │
│ (LoadTest)  │    │  (5432)  │    │ (Consumer)   │    │  Streams   │
└─────────────┘    └──────────┘    └──────────────┘    └────────────┘
```

### Components

1. **Writer** - HTTP API for writing documents to MongoDB
2. **Listener** - Lightweight MongoDB change stream consumer that publishes to Redis
3. **Redis Streams** - Durable message queue for decoupling
4. **Worker(s)** - PostgreSQL writer(s) consuming from Redis (horizontally scalable)
5. **PostgreSQL** - Target database with synced data
6. **k6** - Load testing tool

## Features

✅ **Decoupled Architecture** - Listener never blocked by slow PostgreSQL writes
✅ **Horizontal Scaling** - Run multiple workers for parallel processing
✅ **Fault Isolation** - PostgreSQL issues don't affect MongoDB consumption
✅ **Atomic Writes** - Transaction-based writes prevent data loss/duplicates
✅ **Lag Monitoring** - Built-in metrics for observability
✅ **Persistent Queue** - Redis AOF ensures durability
✅ **At-Least-Once Delivery** - Consumer groups with ACK guarantee delivery

## Quick Start

### Prerequisites
- Docker & Docker Compose
- 8GB+ RAM recommended

### 1. Start All Services

```bash
docker-compose up -d
```

### 2. Verify Services

```bash
docker-compose ps
```

All services should be `Up`:
- mongo (port 27017)
- redis (port 6379)
- postgres (port 5432)
- writer (port 3000)
- listener
- worker

### 3. Run Load Test

```bash
docker-compose exec k6 k6 run /scripts/load.js
```

Default: 1000 requests/second for 60 seconds (~60K events)

### 4. Monitor Progress

**Listener metrics:**
```bash
docker-compose logs -f listener
```

**Worker metrics:**
```bash
docker-compose logs -f worker
```

**Redis Stream status:**
```bash
docker exec redis redis-cli XINFO STREAM change_stream
docker exec redis redis-cli XINFO GROUPS change_stream
```

**PostgreSQL sync status:**
```bash
docker exec postgres psql -U app -d appdb -c "SELECT COUNT(*) FROM orders;"
docker exec postgres psql -U app -d appdb -c "SELECT * FROM worker_state;"
```

## Configuration

### Listener (Change Stream → Redis)

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGO_URI` | - | MongoDB connection string (required) |
| `MONGO_DB` | `app` | Database name |
| `MONGO_COL` | `orders` | Collection name |
| `REDIS_URI` | `redis://redis:6379` | Redis connection string |
| `STREAM_NAME` | `change_stream` | Redis Stream name |
| `FULL_DOCUMENT` | `updateLookup` | Change stream fullDocument mode |

### Worker (Redis → PostgreSQL)

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_URI` | `redis://redis:6379` | Redis connection string |
| `STREAM_NAME` | `change_stream` | Redis Stream to consume |
| `CONSUMER_GROUP` | `pg_writers` | Consumer group name |
| `PG_URI` | - | PostgreSQL connection string (required) |
| `BATCH_SIZE` | `500` | Events per batch |
| `BLOCK_MS` | `1000` | Stream read blocking timeout (ms) |

### Writer (HTTP API)

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGO_URI` | - | MongoDB connection string (required) |
| `MONGO_DB` | `app` | Database name |
| `MONGO_COL` | `orders` | Collection name |

## Scaling

### Horizontal Scaling (Multiple Workers)

Run multiple workers to increase throughput:

```bash
docker-compose up -d --scale worker=3
```

Workers automatically join the consumer group and share the load. Redis ensures each event is processed exactly once across all workers.

### Vertical Scaling

Adjust batch size and concurrency:

```yaml
environment:
  BATCH_SIZE: "1000"     # Larger batches = fewer transactions
  BLOCK_MS: "100"        # Lower timeout = faster polling
```

## Monitoring

### Key Metrics

**Listener:**
- `eventsPublished` - Total events sent to Redis

**Worker:**
- `lag_seconds` - Time since last processed event (alerts if >60s)
- `events_processed` - Total events synced to PostgreSQL
- `queue_length` - In-memory queue depth

**Redis Stream:**
```bash
# Stream length (buffered events)
docker exec redis redis-cli XLEN change_stream

# Consumer group pending messages
docker exec redis redis-cli XPENDING change_stream pg_writers

# Consumer group details
docker exec redis redis-cli XINFO GROUPS change_stream
```

### Health Checks

**Writer API:**
```bash
curl http://localhost:3000/health
# Expected: {"ok":true}
```

**PostgreSQL:**
```bash
docker exec postgres pg_isready -U app
```

## Data Flow

### Insert/Update Flow
1. HTTP POST to Writer API → MongoDB upsert
2. MongoDB triggers change stream event
3. Listener receives event → publishes to Redis Stream
4. Worker(s) consume from Redis Stream
5. Worker fetches fullDocument if missing
6. Worker writes to PostgreSQL in transaction
7. Worker ACKs message in Redis

### Delete Flow
1. Document deleted in MongoDB
2. Change stream emits delete event
3. Listener publishes to Redis
4. Worker deletes from PostgreSQL
5. Worker ACKs message

## Durability Guarantees

✅ **MongoDB → Redis:** At-least-once (listener can replay from resume token)
✅ **Redis → PostgreSQL:** Exactly-once per consumer group (ACK after transaction)
✅ **Resume Tokens:** Stored in PostgreSQL, atomic with data writes
✅ **Redis Persistence:** AOF enabled, survives restarts

## Troubleshooting

### High Lag Warning

**Symptom:** `HIGH LAG DETECTED` in worker logs

**Solutions:**
- Scale workers: `docker-compose up -d --scale worker=3`
- Increase batch size: `BATCH_SIZE=1000`
- Check PostgreSQL performance
- Check Redis Stream length: `XLEN change_stream`

### Events Not Processing

**Check listener:**
```bash
docker-compose logs listener | grep "published events"
```

**Check Redis Stream:**
```bash
docker exec redis redis-cli XLEN change_stream
```

**Check worker consumption:**
```bash
docker-compose logs worker | grep "batch flushed"
```

### Missing fullDocument

**Symptom:** Worker logs show "fullDocument missing, fetching from MongoDB"

**Expected:** Worker queries MongoDB for complete document
**If frequent:** Consider using `FULL_DOCUMENT=required` (fails if unavailable)

### Redis Stream Growing

**Symptom:** `XLEN change_stream` keeps increasing, `pending > 0`

**Causes:**
- Workers down/crashed
- PostgreSQL unreachable
- Worker falling behind (lag)

**Solutions:**
- Check worker logs for errors
- Scale workers
- Increase `BATCH_SIZE`

## Development

### Manual Testing

**Write single document:**
```bash
curl -X POST http://localhost:3000/write \
  -H "Content-Type: application/json" \
  -d '{
    "_id": "test-123",
    "amount": 99.99,
    "currency": "USD",
    "status": "PAID",
    "updatedAt": "2025-12-26T00:00:00Z"
  }'
```

**Verify in PostgreSQL:**
```bash
docker exec postgres psql -U app -d appdb -c "SELECT * FROM orders WHERE id='test-123';"
```

### Resetting Data

```bash
# Stop all services
docker-compose down

# Remove volumes (deletes all data)
docker-compose down -v

# Start fresh
docker-compose up -d
```

## Performance

**Tested Configuration:**
- Load: 1000 req/s for 60s
- Events: ~30,000
- Throughput: ~900 events/second
- Lag: 0 seconds (real-time sync)
- Pending: 0 (100% processed)

**Bottlenecks:**
1. PostgreSQL write speed (batching helps)
2. Network between services
3. Redis Stream read/write speed (rarely)

## License

MIT

## Architecture Decisions

### Why Redis Streams?
- Built-in consumer groups (vs. simple pub/sub)
- Persistent (vs. in-memory queues)
- Lightweight (vs. Kafka)
- ACK support for reliability
- Perfect for single-datacenter CDC

### Why Separate Listener/Worker?
- Listener stays lightweight, never blocked
- Workers can scale independently
- PostgreSQL failures don't affect MongoDB consumption
- Enables multiple destination types (add Elasticsearch worker, etc.)

### Why Batch Processing?
- Reduces PostgreSQL transaction overhead
- Better throughput (900 events/s vs ~100 individual inserts)
- Atomic resume token saves with data

## Support

For issues or questions, check logs:
```bash
docker-compose logs listener
docker-compose logs worker
docker-compose logs writer
```
