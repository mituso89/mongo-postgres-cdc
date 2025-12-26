const { MongoClient } = require("mongodb");
const { createClient } = require("redis");
const pino = require("pino");

const log = pino({ level: process.env.LOG_LEVEL || "info" });

const MONGO_URI = process.env.MONGO_URI;
const MONGO_DB = process.env.MONGO_DB || "app";
const MONGO_COL = process.env.MONGO_COL || "orders";
const REDIS_URI = process.env.REDIS_URI || "redis://redis:6379";
const STREAM_NAME = process.env.STREAM_NAME || "change_stream";
const FULL_DOCUMENT = process.env.FULL_DOCUMENT || "updateLookup";

let shuttingDown = false;
let eventsPublished = 0;

async function main() {
  log.info({ MONGO_URI, REDIS_URI, STREAM_NAME }, "listener starting");

  // Connect to Redis
  const redisClient = createClient({ url: REDIS_URI });
  redisClient.on("error", (err) => log.error({ err }, "Redis error"));
  await redisClient.connect();
  log.info("Connected to Redis");

  // Connect to MongoDB
  const mongoClient = new MongoClient(MONGO_URI, { maxPoolSize: 50 });
  await mongoClient.connect();
  const coll = mongoClient.db(MONGO_DB).collection(MONGO_COL);
  log.info("Connected to MongoDB");

  // Setup change stream
  const pipeline = [
    {
      $match: {
        operationType: { $in: ["insert", "update", "replace", "delete"] },
      },
    },
  ];

  const options = { fullDocument: FULL_DOCUMENT };
  const cs = coll.watch(pipeline, options);

  log.info("Watching change stream...");

  // Handle graceful shutdown
  process.on("SIGTERM", () => {
    log.warn("SIGTERM received - shutting down");
    shuttingDown = true;
  });
  process.on("SIGINT", () => {
    log.warn("SIGINT received - shutting down");
    shuttingDown = true;
  });

  // Metrics logging
  setInterval(() => {
    log.info({ eventsPublished }, "listener metrics");
  }, 10000);

  // Consume change stream and publish to Redis
  for await (const change of cs) {
    if (shuttingDown) break;

    try {
      // Serialize the entire change event
      const event = {
        operationType: change.operationType,
        documentKey: change.documentKey,
        fullDocument: change.fullDocument,
        updateDescription: change.updateDescription,
        resumeToken: change._id,
        timestamp: new Date().toISOString(),
      };

      // Publish to Redis Stream
      await redisClient.xAdd(
        STREAM_NAME,
        "*", // auto-generate ID
        {
          event: JSON.stringify(event),
        }
      );

      eventsPublished++;

      if (eventsPublished % 1000 === 0) {
        log.info({ eventsPublished }, "published events");
      }
    } catch (err) {
      log.error({ err, change }, "failed to publish event to Redis");
    }
  }

  log.info("Change stream ended, shutting down");
  await redisClient.quit();
  await mongoClient.close();
}

main().catch((err) => {
  log.error({ err }, "listener crashed");
  process.exit(1);
});
