// ─────────────────────────────────────────────
// Shared types — used by producer AND consumer
// ─────────────────────────────────────────────

export interface VoteEvent {
  voteId:    string;   // uuid — for idempotency
  pollId:    string;
  optionId:  string;
  userId:    string;   // client-generated session uuid
  timestamp: string;   // ISO 8601
}