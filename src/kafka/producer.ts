// ─────────────────────────────────────────────
// Vote producer
// Publishes one VoteEvent per vote to the "votes" topic.
// ─────────────────────────────────────────────

import { Producer, CompressionTypes } from "kafkajs";
import { v4 as uuid } from "uuid";
import { kafka, VOTES_TOPIC } from "./client";
import type { VoteEvent } from "../types/vote";

let producer: Producer | null = null;

// ── Connect (call once at app startup) ────────
export async function connectProducer(): Promise<void> {
  if (producer) return;

  producer = kafka.producer({
    // Wait for the leader broker to acknowledge the write.
    // "all" (-1) would wait for all replicas — overkill for 1 broker in dev.
    allowAutoTopicCreation: true,
  });

  await producer.connect();
  console.log("[producer] connected");
}

// ── Publish a single vote ─────────────────────
export async function publishVote(
  pollId:   string,
  optionId: string,
  userId:   string,
): Promise<VoteEvent> {
  if (!producer) throw new Error("Producer not connected. Call connectProducer() first.");

  const event: VoteEvent = {
    voteId:    uuid(),     // unique ID — used by consumer for idempotency
    pollId,
    optionId,
    userId,
    timestamp: new Date().toISOString(),
  };

  await producer.send({
    topic: VOTES_TOPIC,

    messages: [
      {
        // Partition key = pollId.
        // All votes for the same poll land on the same partition,
        // preserving order within a poll and enabling efficient consumption.
        key:   pollId,
        value: JSON.stringify(event),

        headers: {
          "content-type": "application/json",
          "schema-version": "1",
        },
      },
    ],

    compression: CompressionTypes.GZIP,
    acks: 1,  // leader ack only — fast enough, durable enough for dev
  });

  console.log(`[producer] published vote ${event.voteId} for option ${optionId}`);
  return event;
}

// ── Graceful shutdown ─────────────────────────
export async function disconnectProducer(): Promise<void> {
  await producer?.disconnect();
  producer = null;
  console.log("[producer] disconnected");
}