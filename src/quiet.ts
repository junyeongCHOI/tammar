const QUIET_MS = 1000;
const FULL_MS = 30_000;
const MAX_POLLS = 4096;

/**
 * Polls that have found nothing for a second. A small read-only check goes before the next ones, so
 * that waiting costs the server little. The full script still runs now and then, and whenever the
 * check leaves any doubt.
 */
export class QuietPolls {
  private readonly polls = new Map<string, { from: number; until: number }>();

  /** Whether the next poll starts with a check. */
  has(key: string): boolean {
    const poll = this.polls.get(key);
    if (!poll) return false;
    const now = performance.now();
    return now >= poll.from && now < poll.until;
  }

  /** Record a poll that ran the full script, after a check or without one. */
  ran(key: string, found: boolean, checked: boolean): void {
    if (found) {
      this.polls.delete(key);
      return;
    }
    const now = performance.now();
    const from = this.polls.get(key)?.from;
    if (from === undefined && this.polls.size >= MAX_POLLS) this.polls.delete(this.polls.keys().next().value!);
    // A pause or a limit holds the work back. Checking first would only add to every poll.
    const next = checked ? now + FULL_MS : from ?? now + QUIET_MS;
    this.polls.set(key, { from: next, until: Math.max(now, next) + FULL_MS });
  }
}
