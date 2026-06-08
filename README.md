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

## Some screenshots from Votecast:

<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/972962a5-726a-497f-b40f-911245592eb3" />
<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/c57d32e4-3ab3-48bf-a96c-c0a7d0be1377" />
<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/b9ed3f7d-bc30-4645-95fa-34aa2b93a14d" />
<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/b7da8b30-dfad-41fb-b7e4-d8e52e4d81d6" />
<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/c93bff8c-9221-47c2-b4ab-6602ee1045c5" />




