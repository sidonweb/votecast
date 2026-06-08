// ─────────────────────────────────────────────
// Entry point — complete, all modules wired
// ─────────────────────────────────────────────

import "dotenv/config";
import http from "http";
import express from "express";
import { connectProducer } from "./kafka/producer";
import {
    connectConsumer, startConsuming,
    setBroadcast
} from "./kafka/consumer";
import { createWsServer, broadcastVoteUpdate } from "./ws/server";
import pollsRouter from "./routes/polls";
import leaderboardRouter from "./routes/leaderboard";
import { errorHandler } from "./middleware/errorHandler";

const app = express();
const server = http.createServer(app);

app.use(express.json());
app.use(express.static("public"));

// ── Routes ────────────────────────────────────
app.get("/health", (_req, res) => res.json({ status: "ok" }));
app.use("/polls", pollsRouter);
app.use("/leaderboard", leaderboardRouter);
app.use(errorHandler);  // must be last

// ── Boot ──────────────────────────────────────
async function start() {
    await connectProducer();

    await connectConsumer();
    setBroadcast((pollId, optionId) => {
        broadcastVoteUpdate(pollId, optionId).catch(console.error);
    });
    startConsuming();

    createWsServer(server);

    const PORT = process.env.PORT ?? 3000;
    server.listen(PORT, () => {
        console.log(`[app] http://localhost:${PORT}`);
        console.log(`[app] ws://localhost:${PORT}`);
    });

    const shutdown = async (sig: string) => {
        console.log(`\n[app] ${sig} — shutting down`);
        server.close();
        const { disconnectProducer } = await import("./kafka/producer");
        const { disconnectConsumer } = await import("./kafka/consumer");
        await Promise.all([disconnectProducer(), disconnectConsumer()]);
        process.exit(0);
    };
    process.on("SIGTERM", () => shutdown("SIGTERM"));
    process.on("SIGINT", () => shutdown("SIGINT"));
}

start().catch((err) => { console.error(err); process.exit(1); });