const { MongoClient } = require("mongodb");
const { Pool } = require("pg");
const { createClient } = require("redis");
const pino = require("pino");

const log = pino({ level: process.env.LOG_LEVEL || "info" });

const MONGO_URI = process.env.MONGO_URI;
const MONGO_DB = process.env.MONGO_DB || "app";
const MONGO_COL = process.env.MONGO_COL || "orders";

const PG_URI = process.env.PG_URI;
const REDIS_URI = process.env.REDIS_URI || "redis://redis:6379";
const STREAM_NAME = process.env.STREAM_NAME || "change_stream";
const CONSUMER_GROUP = process.env.CONSUMER_GROUP || "pg_writers";
const CONSUMER_NAME = process.env.CONSUMER_NAME || `worker_${Date.now()}`;

const BATCH_SIZE = parseInt(process.env.BATCH_SIZE || "500", 10);
const BLOCK_MS = parseInt(process.env.BLOCK_MS || "1000", 10);

const queue = [];
let flushing = false;
let shuttingDown = false;

const pool = new Pool({
  connectionString: PG_URI,
  max: 30,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

let mongoCollection;

async function loadLastProcessedId() {
  const { rows } = await pool.query(
    "SELECT resume_token FROM worker_state WHERE id='cs_worker'"
  );
  const lastId = rows?.[0]?.resume_token?.lastId || null;
  return lastId;
}

async function saveLastProcessedId(client, lastId, eventsCount) {
  await client.query(
    `UPDATE worker_state
     SET resume_token=jsonb_build_object('lastId', $1::text),
         last_event_ts=now(),
         events_processed=events_processed+$2,
         last_flush_ts=now()
     WHERE id='cs_worker'`,
    [lastId, eventsCount]
  );
}

async function mapEvent(event) {
  // Handle deletes
  if (event.operationType === "delete") {
    return {
      op: "delete",
      id: String(event.documentKey._id),
      data: null,
    };
  }

  let doc = event.fullDocument;

  // If fullDocument is not available, fetch it from MongoDB
  if (!doc) {
    const id = event.documentKey?._id;
    log.warn({ id, operationType: event.operationType }, "fullDocument missing, fetching from MongoDB");

    doc = await mongoCollection.findOne({ _id: id });

    if (!doc) {
      // Document was deleted between event and query
      log.warn({ id }, "document not found in MongoDB, treating as delete");
      return {
        op: "delete",
        id: String(id),
        data: null,
      };
    }
  }

  return {
    op: "upsert",
    id: String(doc._id),
    data: doc,
  };
}

async function flushBatch(batch, redisClient) {
  if (!batch.length) return;

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    // Separate upserts and deletes
    const upserts = batch.filter((x) => x.mapped.op === "upsert");
    const deletes = batch.filter((x) => x.mapped.op === "delete");

    // UPSERT batch
    if (upserts.length) {
      const values = [];
      const placeholders = upserts.map((r, i) => {
        const idx = i * 2;
        values.push(r.mapped.id, r.mapped.data);
        return `($${idx + 1}, $${idx + 2}::jsonb, now())`;
      });

      const sql = `
        INSERT INTO orders (id, data, updated_at)
        VALUES ${placeholders.join(",")}
        ON CONFLICT (id)
        DO UPDATE SET
          data = EXCLUDED.data,
          updated_at = now();
      `;

      await client.query(sql, values);
    }

    // DELETE batch
    if (deletes.length) {
      const ids = deletes.map((d) => d.mapped.id);
      await client.query(`DELETE FROM orders WHERE id = ANY($1)`, [ids]);
    }

    // Save last processed Redis Stream ID
    const lastMessageId = batch[batch.length - 1].messageId;
    await saveLastProcessedId(client, lastMessageId, batch.length);

    await client.query("COMMIT");

    // ACK messages in Redis
    const messageIds = batch.map((x) => x.messageId);
    await redisClient.xAck(STREAM_NAME, CONSUMER_GROUP, messageIds);

    log.info({ count: batch.length, lastMessageId }, "batch flushed");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

async function monitorLag() {
  while (!shuttingDown) {
    await new Promise((r) => setTimeout(r, 10000));

    try {
      const { rows } = await pool.query(
        `SELECT
           last_event_ts,
           events_processed,
           EXTRACT(EPOCH FROM (now() - last_event_ts)) as lag_seconds
         FROM worker_state
         WHERE id='cs_worker'`
      );

      if (rows?.[0]?.last_event_ts) {
        const { lag_seconds, events_processed } = rows[0];
        log.info(
          {
            lag_seconds: parseFloat(lag_seconds).toFixed(2),
            events_processed,
            queue_length: queue.length,
          },
          "worker lag"
        );

        if (lag_seconds > 60) {
          log.warn({ lag_seconds }, "HIGH LAG DETECTED");
        }
      }
    } catch (err) {
      log.error({ err }, "failed to monitor lag");
    }
  }
}

async function main() {
  log.info({ BATCH_SIZE, CONSUMER_GROUP, CONSUMER_NAME }, "worker config");

  // Connect to MongoDB (for fetching missing fullDocuments)
  const mongoClient = new MongoClient(MONGO_URI, { maxPoolSize: 50 });
  await mongoClient.connect();
  mongoCollection = mongoClient.db(MONGO_DB).collection(MONGO_COL);
  log.info("Connected to MongoDB");

  // Connect to Redis
  const redisClient = createClient({ url: REDIS_URI });
  redisClient.on("error", (err) => log.error({ err }, "Redis error"));
  await redisClient.connect();
  log.info("Connected to Redis");

  // Create consumer group (ignore error if exists)
  try {
    await redisClient.xGroupCreate(STREAM_NAME, CONSUMER_GROUP, "0", {
      MKSTREAM: true,
    });
    log.info({ CONSUMER_GROUP }, "created consumer group");
  } catch (err) {
    if (err.message.includes("BUSYGROUP")) {
      log.info({ CONSUMER_GROUP }, "consumer group already exists");
    } else {
      throw err;
    }
  }

  // Start monitoring
  monitorLag();

  // Handle shutdown
  process.on("SIGTERM", () => {
    log.warn("SIGTERM received - shutting down");
    shuttingDown = true;
  });
  process.on("SIGINT", () => {
    log.warn("SIGINT received - shutting down");
    shuttingDown = true;
  });

  const lastProcessedId = await loadLastProcessedId();
  const startId = lastProcessedId || ">";
  log.info({ startId }, "starting consumption");

  // Main consumption loop
  while (!shuttingDown) {
    try {
      // Read from Redis Stream
      const messages = await redisClient.xReadGroup(
        CONSUMER_GROUP,
        CONSUMER_NAME,
        [
          {
            key: STREAM_NAME,
            id: startId === ">" ? ">" : startId, // ">" means only new messages
          },
        ],
        {
          COUNT: BATCH_SIZE,
          BLOCK: BLOCK_MS,
        }
      );

      if (!messages || messages.length === 0) {
        continue;
      }

      const streamMessages = messages[0].messages;

      // Map events
      const batch = [];
      for (const msg of streamMessages) {
        try {
          const event = JSON.parse(msg.message.event);
          const mapped = await mapEvent(event);
          batch.push({ messageId: msg.id, mapped });
        } catch (err) {
          log.error({ err, messageId: msg.id }, "failed to map event");
          // ACK the bad message to move forward
          await redisClient.xAck(STREAM_NAME, CONSUMER_GROUP, msg.id);
        }
      }

      // Flush batch
      if (batch.length > 0) {
        await flushBatch(batch, redisClient);
      }
    } catch (err) {
      log.error({ err }, "consumption error");
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  log.info("shutting down gracefully");
  await redisClient.quit();
  await mongoClient.close();
  await pool.end();
}

main().catch((err) => {
  log.error({ err }, "worker crashed");
  process.exit(1);
});
