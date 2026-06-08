// ─────────────────────────────────────────────
// WebSocket server
//
// Clients connect and subscribe to a poll:
//   → send: { type: "subscribe", pollId: "uuid" }
//
// Server broadcasts on every committed vote:
//   ← send: { type: "vote_update", pollId, optionId, counts: [...] }
//
// One ws.Server shares the existing HTTP server (no extra port).
// ─────────────────────────────────────────────

import { WebSocketServer, WebSocket } from "ws";
import { IncomingMessage, Server } from "http";
import { prisma } from "../lib/prisma";

// pollId → Set of connected WebSocket clients
const rooms = new Map<string, Set<WebSocket>>();

export function createWsServer(httpServer: Server): WebSocketServer {
  const wss = new WebSocketServer({ server: httpServer });

  wss.on("connection", (ws: WebSocket, req: IncomingMessage) => {
    console.log(`[ws] client connected (${wss.clients.size} total)`);

    let subscribedPollId: string | null = null;

    // ── Incoming messages from browser ──────────
    ws.on("message", (data) => {
      try {
        const msg = JSON.parse(data.toString());

        if (msg.type === "subscribe" && typeof msg.pollId === "string") {
          const pollId = msg.pollId;

          // Leave previous room if re-subscribing
          if (subscribedPollId) {
            rooms.get(subscribedPollId)?.delete(ws);
          }

          subscribedPollId = pollId;

          if (!rooms.has(pollId)) {
            rooms.set(pollId, new Set());
          }
          rooms.get(pollId)!.add(ws);

          console.log(`[ws] client subscribed to poll ${pollId}`);

          // Send current counts immediately so UI is not stale on join
          sendCurrentCounts(ws, pollId);
        }
      } catch {
        console.warn("[ws] could not parse message:", data.toString());
      }
    });

    // ── Cleanup on disconnect ────────────────────
    ws.on("close", () => {
      if (subscribedPollId) {
        rooms.get(subscribedPollId)?.delete(ws);
      }
      console.log(`[ws] client disconnected (${wss.clients.size} remaining)`);
    });

    ws.on("error", (err) => {
      console.error("[ws] socket error:", err.message);
    });
  });

  return wss;
}

// ── Called by the Kafka consumer after every committed vote ──
export async function broadcastVoteUpdate(
  pollId: string,
  optionId: string,
): Promise<void> {
  const room = rooms.get(pollId);
  if (!room || room.size === 0) return; // nobody watching this poll

  // Fetch fresh counts from Postgres
  const counts = await getOptionCounts(pollId);

  const payload = JSON.stringify({
    type:     "vote_update",
    pollId,
    optionId, // which option just got a vote (for UI highlight)
    counts,   // [{ optionId, text, votes }]
  });

  let sent = 0;
  for (const client of room) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
      sent++;
    }
  }
  console.log(`[ws] broadcasted to ${sent} client(s) in poll ${pollId}`);
}

// ── Helpers ──────────────────────────────────

async function getOptionCounts(pollId: string) {
  const options = await prisma.option.findMany({
    where: { pollId },
    include: { _count: { select: { votes: true } } },
    orderBy: { id: "asc" },
  });

  return options.map((o) => ({
    optionId: o.id,
    text:     o.text,
    votes:    o._count.votes,
  }));
}

async function sendCurrentCounts(ws: WebSocket, pollId: string) {
  try {
    const counts = await getOptionCounts(pollId);
    ws.send(JSON.stringify({ type: "vote_update", pollId, optionId: null, counts }));
  } catch (err) {
    console.error("[ws] failed to send initial counts:", err);
  }
}
