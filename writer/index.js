const express = require("express");
const { MongoClient } = require("mongodb");

const MONGO_URI = process.env.MONGO_URI;
const MONGO_DB = process.env.MONGO_DB || "app";
const MONGO_COL = process.env.MONGO_COL || "orders";

const app = express();
app.use(express.json({ limit: "1mb" }));

(async () => {
  const client = new MongoClient(MONGO_URI, { maxPoolSize: 100 });
  await client.connect();
  const coll = client.db(MONGO_DB).collection(MONGO_COL);

  app.post("/write", async (req, res) => {
    try {
      const doc = req.body;
      if (!doc || doc._id === undefined || doc._id === null) {
        return res.status(400).json({ error: "_id required" });
      }

      // Upsert (insert or update)
      await coll.updateOne({ _id: doc._id }, { $set: doc }, { upsert: true });

      return res.json({ ok: true });
    } catch (err) {
      console.error("writer error:", err);
      return res.status(500).json({ error: "internal" });
    }
  });

  app.get("/    ", (req, res) => res.json({ ok: true }));

  app.listen(3000, () => console.log("Writer API listening on :3000"));
})();
