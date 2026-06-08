// ─────────────────────────────────────────────
// Manual smoke test — run with ts-node to verify
// the producer can reach Kafka and publish a vote.
//
// Usage:
//   npx ts-node src/kafka/producer.test.ts
//
// Then open http://localhost:8080 (Kafka UI)
// and check the "votes" topic for the message.
// ─────────────────────────────────────────────

import { connectProducer, publishVote, disconnectProducer } from "./producer";

async function run() {
  console.log("Connecting to Kafka...");
  await connectProducer();

  const fakePollId   = "poll-001";
  const fakeOptionId = "option-A";
  const fakeUserId   = "user-test-123";

  console.log("Publishing test vote...");
  const event = await publishVote(fakePollId, fakeOptionId, fakeUserId);

  console.log("Published event:", JSON.stringify(event, null, 2));

  await disconnectProducer();
  console.log("Done. Check Kafka UI → votes topic.");
}

run().catch((err) => {
  console.error("Producer test failed:", err);
  process.exit(1);
});