// ─────────────────────────────────────────────
// Kafka client — single shared instance
// Import this everywhere; never create a new Kafka() elsewhere.
// ─────────────────────────────────────────────

import { Kafka, logLevel } from "kafkajs";

export const VOTES_TOPIC = process.env.KAFKA_TOPIC ?? "votes";

export const kafka = new Kafka({
  clientId: "polling-app",
  brokers:  [process.env.KAFKA_BROKER ?? "localhost:9092"],
  logLevel: logLevel.WARN,   // keep console clean in dev

  // Retry connecting — Kafka takes ~20s to be fully ready after Docker starts
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});