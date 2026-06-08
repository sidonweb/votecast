// ─────────────────────────────────────────────
// Leaderboard route
//
//   GET /leaderboard?limit=10
//
// Returns the top-voted options across ALL polls,
// sorted by vote count descending.
// ─────────────────────────────────────────────

import { Router, Request, Response, NextFunction } from "express";
import { prisma } from "../lib/prisma";

const router = Router();

router.get("/", async (req: Request, res: Response, next: NextFunction) => {
  try {
    const limit = Math.min(parseInt(req.query.limit as string) || 10, 50);

    // Step 1: group votes by optionId, take top N
    const topOptions = await prisma.vote.groupBy({
      by:      ["optionId"],
      _count:  { optionId: true },
      orderBy: { _count: { optionId: "desc" } },
      take:    limit,
    });

    if (topOptions.length === 0) {
      res.json({ leaderboard: [], generatedAt: new Date().toISOString() });
      return;
    }

    // Step 2: hydrate option text + poll question in one query
    const optionIds = topOptions.map((r) => r.optionId);
    const options   = await prisma.option.findMany({
      where:   { id: { in: optionIds } },
      include: { poll: { select: { id: true, question: true } } },
    });

    const optionMap = new Map(options.map((o) => [o.id, o]));
    const totalVotes = topOptions.reduce((sum, r) => sum + r._count.optionId, 0);

    const leaderboard = topOptions.map((row, index) => {
      const option = optionMap.get(row.optionId);
      return {
        rank:     index + 1,
        optionId: row.optionId,
        text:     option?.text    ?? "unknown",
        pollId:   option?.poll.id ?? "unknown",
        poll:     option?.poll.question ?? "unknown",
        votes:    row._count.optionId,
        share:    totalVotes > 0
          ? Math.round((row._count.optionId / totalVotes) * 100)
          : 0,
      };
    });

    res.json({
      leaderboard,
      total:       totalVotes,
      generatedAt: new Date().toISOString(),
    });
  } catch (err) {
    next(err);
  }
});

export default router;
