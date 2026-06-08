// ─────────────────────────────────────────────
// Reference queries — copy these into your services
// ─────────────────────────────────────────────
import { prisma } from "../lib/prisma" 

// ── Get a poll with live vote counts ──────────
export async function getPollWithCounts(pollId: string) {
  const poll = await prisma.poll.findUniqueOrThrow({
    where: { id: pollId },
    include: {
      options: {
        include: {
          _count: { select: { votes: true } },
        },
      },
    },
  });

  return {
    id: poll.id,
    question: poll.question,
    // @ts-ignore
    options: poll.options.map((o) => ({
      id: o.id,
      text: o.text,
      votes: o._count.votes,
    })),
  };
}

// ── Record a single vote (called by Kafka consumer) ──
export async function recordVote(optionId: string, userId: string) {
  return prisma.vote.create({
    data: { optionId, userId },
  });
}

// ── Leaderboard: top options across all polls ─
export async function getLeaderboard(limit = 10) {
  const results = await prisma.vote.groupBy({
    by: ["optionId"],
    _count: { optionId: true },
    orderBy: { _count: { optionId: "desc" } },
    take: limit,
  });

  // @ts-ignore
  const optionIds = results.map((r) => r.optionId);

  const options = await prisma.option.findMany({
    where: { id: { in: optionIds } },
    include: { poll: { select: { question: true } } },
  });
  // @ts-ignore
  return results.map((r) => {
    // @ts-ignore
    const option = options.find((o) => o.id === r.optionId)!;
    return {
      optionId: r.optionId,
      text: option.text,
      poll: option.poll.question,
      votes: r._count.optionId,
    };
  });
}