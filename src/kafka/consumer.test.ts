// ─────────────────────────────────────────────
// End-to-end smoke test — producer → Kafka → consumer → Postgres
//
// Usage (with Docker running):
//   npx ts-node src/kafka/consumer.test.ts
//
// What it does:
//   1. Starts the consumer
//   2. Publishes 3 votes via the producer
//   3. Waits for them to land in Postgres
//   4. Prints vote counts per option
// ─────────────────────────────────────────────

import "dotenv/config";
import { connectProducer, publishVote, disconnectProducer } from "./producer";
import { connectConsumer, startConsuming, disconnectConsumer } from "./consumer";

import { prisma } from "../lib/prisma" 
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function run() {
  const poll = await prisma.poll.findFirstOrThrow({ include: { options: true } });
  const [optA, optB] = poll.options;
  console.log(`Using poll: "${poll.question}"`);

  await connectConsumer();
  startConsuming();

  await connectProducer();
  await publishVote(poll.id, optA.id, "user-smoke-1");
  await publishVote(poll.id, optA.id, "user-smoke-2");
  await publishVote(poll.id, optB.id, "user-smoke-3");

  console.log("Waiting 5s for consumer to process...");
  await sleep(5000);

  const counts = await prisma.vote.groupBy({
    by: ["optionId"],
    where: { option: { pollId: poll.id } },
    _count: { optionId: true },
    orderBy: { _count: { optionId: "desc" } },
  });

  console.log("\nVote counts in Postgres:");
  for (const row of counts) {
    const opt = poll.options.find((o) => o.id === row.optionId);
    console.log(`  ${opt?.text ?? row.optionId}: ${row._count.optionId} votes`);
  }

  await disconnectProducer();
  await disconnectConsumer();
  await prisma.$disconnect();
}

run().catch((err) => { console.error("Test failed:", err); process.exit(1); });