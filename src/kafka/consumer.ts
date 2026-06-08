// ─────────────────────────────────────────────
// Vote consumer
// Reads from the "votes" topic, writes to PostgreSQL,
// then signals the WebSocket broadcaster.
// ─────────────────────────────────────────────

import { Consumer, EachMessagePayload } from "kafkajs";
import { Prisma } from "@prisma/client";
import { kafka, VOTES_TOPIC } from "./client";
import type { VoteEvent } from "../types/vote";

import { prisma } from "../lib/prisma";

// Injected after the WebSocket server is set up (Module 6)
type BroadcastFn = (pollId: string, optionId: string) => void;
let broadcast: BroadcastFn = () => {};
export function setBroadcast(fn: BroadcastFn) {
  broadcast = fn;
}

let consumer: Consumer | null = null;

// ── Connect & subscribe ───────────────────────
export async function connectConsumer(): Promise<void> {
  consumer = kafka.consumer({
    groupId: "polling-consumer-group",

    // If no committed offset exists (first run), start from
    // the very beginning of the topic — catch all past votes.
    // Change to "latest" to only process new votes going forward.
    sessionTimeout:   30000,
    heartbeatInterval: 3000,
  });

  await consumer.connect();

  await consumer.subscribe({
    topic:     VOTES_TOPIC,
    fromBeginning: true,
  });

  console.log("[consumer] connected and subscribed to", VOTES_TOPIC);
}

// ── Start consuming ───────────────────────────
export async function startConsuming(): Promise<void> {
  if (!consumer) throw new Error("Consumer not connected. Call connectConsumer() first.");

  await consumer.run({
    // Process one message at a time.
    // eachBatch would be faster at scale, but harder to reason about here.
    eachMessage: async (payload: EachMessagePayload) => {
      await handleMessage(payload);
    },
  });
}

// ── Core message handler ──────────────────────
async function handleMessage({ topic, partition, message }: EachMessagePayload) {
  // 1. Parse
  const raw = message.value?.toString();
  if (!raw) {
    console.warn("[consumer] empty message — skipping");
    return;
  }

  let event: VoteEvent;
  try {
    event = JSON.parse(raw);
  } catch {
    console.error("[consumer] invalid JSON — skipping:", raw);
    return;
  }

  console.log(
    `[consumer] topic=${topic} partition=${partition} offset=${message.offset}`,
    `voteId=${event.voteId}`,
  );

  // 2. Validate shape
  if (!event.voteId || !event.optionId || !event.userId || !event.pollId) {
    console.error("[consumer] malformed event — skipping:", event);
    return;
  }

  // 3. Write to PostgreSQL (idempotent — duplicate voteId is silently ignored)
  try {
    await prisma.vote.create({
      data: {
        id:       event.voteId,   // producer-stamped uuid → idempotency key
        optionId: event.optionId,
        userId:   event.userId,
      },
    });

    console.log(`[consumer] ✓ vote ${event.voteId} saved`);

    // 4. Trigger WebSocket broadcast
    broadcast(event.pollId, event.optionId);

  } catch (err) {
    // Unique constraint violation = duplicate delivery. Safe to ignore.
    if (
      err instanceof Prisma.PrismaClientKnownRequestError &&
      err.code === "P2002"
    ) {
      console.warn(`[consumer] duplicate vote ${event.voteId} — skipping`);
      return; // do NOT re-throw — let Kafka commit the offset
    }

    // Any other error: re-throw so Kafka does NOT commit the offset.
    // The message will be retried on next consumer restart.
    console.error("[consumer] DB write failed — will retry:", err);
    throw err;
  }
}

// ── Graceful shutdown ─────────────────────────
export async function disconnectConsumer(): Promise<void> {
  await consumer?.disconnect();
  await prisma.$disconnect();
  consumer = null;
  console.log("[consumer] disconnected");
}
