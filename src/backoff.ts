const MAX_REST_MS = 8000;

/** Spaces out background checks that keep finding nothing to do. */
export class Backoff {
  private wait = 0;
  private until = 0;

  constructor(private readonly interval: number) {}

  get resting(): boolean {
    return performance.now() < this.until;
  }

  /** Double the wait, but be back for the next known deadline. */
  rest(deadlineMs = Infinity): void {
    this.wait = Math.max(this.interval, Math.min(this.wait * 2, 16 * this.interval, MAX_REST_MS));
    this.until = performance.now() + Math.min(this.wait, deadlineMs);
  }

  reset(): void {
    this.wait = this.until = 0;
  }
}
