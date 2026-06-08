// ─────────────────────────────────────────────
// Poll routes
//
//   POST   /polls              → create a poll
//   GET    /polls              → list all active polls
//   GET    /polls/:id          → get poll + live vote counts
//   POST   /polls/:id/vote     → cast a vote (publishes to Kafka)
//   DELETE /polls/:id          → close a poll
// ─────────────────────────────────────────────

import { Router, Request, Response, NextFunction } from "express";
import { Prisma }                                  from "@prisma/client";
import { publishVote }                             from "../kafka/producer";
import { prisma }                                  from "../lib/prisma";

const router = Router();

// ── POST /polls ───────────────────────────────
// Body: { question: string, options: string[] }
router.post("/", async (req: Request, res: Response, next: NextFunction) => {
  try {
    const { question, options } = req.body;

    if (!question || typeof question !== "string" || question.trim().length === 0) {
      res.status(400).json({ error: "question is required" });
      return;
    }
    if (!Array.isArray(options) || options.length < 2) {
      res.status(400).json({ error: "at least 2 options required" });
      return;
    }

    const poll = await prisma.poll.create({
      data: {
        question: question.trim(),
        options: {
          create: options
            .filter((o) => typeof o === "string" && o.trim().length > 0)
            .map((o) => ({ text: o.trim() })),
        },
      },
      include: { options: true },
    });

    res.status(201).json(poll);
  } catch (err) {
    next(err);
  }
});

// ── GET /polls ────────────────────────────────
router.get("/", async (_req: Request, res: Response, next: NextFunction) => {
  try {
    const polls = await prisma.poll.findMany({
      where:   { isActive: true },
      orderBy: { createdAt: "desc" },
      include: {
        options: {
          include: { _count: { select: { votes: true } } },
        },
      },
    });

    res.json(
      polls.map((p) => ({
        id:        p.id,
        isActive:  p.isActive,
        question:  p.question,
        createdAt: p.createdAt,
        totalVotes: p.options.reduce((sum, o) => sum + o._count.votes, 0),
        options:   p.options.map((o) => ({
          id:    o.id,
          text:  o.text,
          votes: o._count.votes,
        })),
      })),
    );
  } catch (err) {
    next(err);
  }
});

// ── GET /polls/:id ────────────────────────────
router.get("/:id", async (req: Request, res: Response, next: NextFunction) => {
  try {
    const poll = await prisma.poll.findUniqueOrThrow({
      where:   { id: req.params.id },
      include: {
        options: {
          include: { _count: { select: { votes: true } } },
        },
      },
    });

    const totalVotes = poll.options.reduce((sum, o) => sum + o._count.votes, 0);

    res.json({
      id:         poll.id,
      question:   poll.question,
      isActive:   poll.isActive,
      createdAt:  poll.createdAt,
      totalVotes,
      options: poll.options.map((o) => ({
        id:      o.id,
        text:    o.text,
        votes:   o._count.votes,
        percent: totalVotes > 0
          ? Math.round((o._count.votes / totalVotes) * 100)
          : 0,
      })),
    });
  } catch (err) {
    if (
      err instanceof Prisma.PrismaClientKnownRequestError &&
      err.code === "P2025"
    ) {
      res.status(404).json({ error: "poll not found" });
      return;
    }
    next(err);
  }
});

// ── POST /polls/:id/vote ──────────────────────
// Body: { optionId: string, userId: string }
router.post("/:id/vote", async (req: Request, res: Response, next: NextFunction) => {
  try {
    const { optionId, userId } = req.body;

    if (!optionId || typeof optionId !== "string") {
      res.status(400).json({ error: "optionId is required" });
      return;
    }
    if (!userId || typeof userId !== "string") {
      res.status(400).json({ error: "userId is required" });
      return;
    }

    // Verify the option belongs to this poll
    const option = await prisma.option.findFirst({
      where: { id: optionId, pollId: req.params.id },
    });
    if (!option) {
      res.status(404).json({ error: "option not found for this poll" });
      return;
    }

    // Verify the poll is still active
    const poll = await prisma.poll.findUnique({ where: { id: req.params.id } });
    if (!poll?.isActive) {
      res.status(409).json({ error: "poll is closed" });
      return;
    }

    // Publish to Kafka — consumer will write to DB and trigger WS broadcast
    const event = await publishVote(req.params.id, optionId, userId);

    res.status(202).json({
      message: "vote received",
      voteId:  event.voteId,
    });
  } catch (err) {
    next(err);
  }
});

// ── DELETE /polls/:id ─────────────────────────
router.delete("/:id", async (req: Request, res: Response, next: NextFunction) => {
  try {
    await prisma.poll.update({
      where: { id: req.params.id },
      data:  { isActive: false },
    });
    res.json({ message: "poll closed" });
  } catch (err) {
    if (
      err instanceof Prisma.PrismaClientKnownRequestError &&
      err.code === "P2025"
    ) {
      res.status(404).json({ error: "poll not found" });
      return;
    }
    next(err);
  }
});

export default router;
