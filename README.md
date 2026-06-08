# Polling System

Real-time polling with Kafka, Zookeeper, WebSockets, and PostgreSQL.

## Stack
- **Node.js + Express** — REST API
- **Apache Kafka + Zookeeper** — durable vote queue
- **PostgreSQL + Prisma** — persistence
- **WebSockets (ws)** — real-time broadcast

## Quick start

```bash
# 1. Start infrastructure
docker compose up -d

# 2. Install dependencies
npm install

# 3. Set up env
cp .env.example .env

# 4. Run migrations + seed
npx prisma migrate dev --name init
npm run seed

# 5. Start the server
npm run dev
```

## API

| Method | Route | Description |
|--------|-------|-------------|
| POST | /polls | Create a poll |
| GET | /polls | List all polls |
| GET | /polls/:id | Get poll + live counts |
| POST | /polls/:id/vote | Cast a vote |
| DELETE | /polls/:id | Close a poll |
| GET | /leaderboard | Top options across all polls |
| GET | /health | Health check |

## WebSocket protocol

Connect to `ws://localhost:3000`

**Subscribe:** `{ "type": "subscribe", "pollId": "<id>" }`

**Receive:** `{ "type": "vote_update", "pollId", "optionId", "counts": [{ "optionId", "text", "votes" }] }`

## Vote flow

```
Browser → POST /polls/:id/vote
        → Kafka producer (votes topic)
        → Kafka consumer
        → PostgreSQL (prisma.vote.create)
        → WebSocket broadcast → all subscribed browsers
```