// ─────────────────────────────────────────────
// Global error handler — mount LAST in index.ts
// ─────────────────────────────────────────────

import { Request, Response, NextFunction } from "express";

export function errorHandler(
  err: Error,
  _req: Request,
  res: Response,
  _next: NextFunction,
) {
  console.error("[api] unhandled error:", err.message);
  res.status(500).json({ error: "internal server error" });
}