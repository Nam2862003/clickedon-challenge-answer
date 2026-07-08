import { extractJson } from "./extract-json";
import { mockStream, type MockBehavior, type MockState } from "./anthropic-mock";

export interface GenerateInput {
  /** Drives the mock streaming client (see anthropic-mock.ts). */
  behavior: MockBehavior;
  /** Hands the finished draft to the next pipeline stage. May reject. */
  advanceToNextStage: () => Promise<void>;
  /** Returns true once the draft passes review. Scripted by callers/tests. */
  reviewPasses: (attempt: number) => boolean;
}

export interface GenerateResult {
  status: "ok" | "error";
  attempts: number;
}

const MAX_REVISIONS = 3;

/**
 * Runs one content-generation pass: stream a draft, extract it, revise until it
 * passes review, then hand off to the next stage.
 *
 * This is a faithful (stripped-down) reproduction of the real pipeline — and it
 * ships with three real bugs from that pipeline. Your job is to fix them so the
 * test suite passes. See the README for the symptoms. (Do not edit the tests.)
 */
function isRetryableError(error: unknown): boolean {
  if (error instanceof Error && error.message === "No fenced JSON block found") {
    return true;
  }

  if (typeof error === "object" && error !== null && "status" in error) {
    return (error as { status?: number }).status === 429;
  }

  return false;
}

async function streamDraft(
  behavior: MockBehavior,
  state: MockState,
): Promise<unknown> {
  let lastError: unknown;

  for (let attempt = 0; attempt < MAX_REVISIONS; attempt += 1) {
    try {
      const text = await mockStream(behavior, state);
      return extractJson(text);
    } catch (error) {
      lastError = error;

      if (attempt >= MAX_REVISIONS - 1 || !isRetryableError(error)) {
        throw error;
      }
    }
  }

  throw lastError ?? new Error("Failed to generate draft");
}

export async function generate(input: GenerateInput): Promise<GenerateResult> {
  const state: MockState = { calls: 0 };

  try {
    await streamDraft(input.behavior, state);
  } catch {
    return { status: "error", attempts: 0 };
  }

  // Revise until the draft passes review, but stop after a bounded number of
  // passes so the pipeline does not spin forever.
  let attempts = 0;
  while (attempts < MAX_REVISIONS) {
    if (input.reviewPasses(attempts)) {
      try {
        await input.advanceToNextStage();
        return { status: "ok", attempts };
      } catch {
        return { status: "error", attempts };
      }
    }

    attempts += 1;
  }

  return { status: "error", attempts };
}

export { MAX_REVISIONS };
