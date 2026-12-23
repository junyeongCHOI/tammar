export interface GroupDefinition {
  lane: string;
  name: string;
  config: Record<string, unknown>;
}

const MISSING = /unknown consumer group|no subscriber for event type|required consumer group missing or not subscribed/;
const CHECK_MS = 5000;

/**
 * Consumer groups that this client created. A data loss also removes the store's birth mark,
 * which tells a lost group from a deleted one.
 */
export class DeclaredGroups {
  private readonly groups = new Map<string, GroupDefinition>();
  private born?: string;
  private restoredAt = -Infinity;
  private checkedAt = 0;
  private active?: Promise<boolean>;

  constructor(private readonly run: (op: string, params: object) => Promise<any>) {}

  get(lane: string, name: string) { return this.groups.get(lane + '|' + name); }

  delete(lane: string, name: string) { this.groups.delete(lane + '|' + name); }

  async add(group: GroupDefinition) {
    this.groups.set(group.lane + '|' + group.name, group);
    // Without a mark, a missing group counts as deleted.
    if (this.born === undefined) this.born = await this.mark().catch(() => undefined);
  }

  private async mark(): Promise<string | undefined> {
    return (await this.run('e:born', {}))?.toString();
  }

  /** Whether to send a refused call again. Nothing of it was executed. */
  async recover(error: unknown): Promise<boolean> {
    if (!this.groups.size || !(error instanceof Error) || !MISSING.test(error.message)) return false;
    return this.check();
  }

  /** Dispatch reads report no missing group, so an idle one looks for a data loss now and then. */
  async checkIdle() {
    if (!this.groups.size || performance.now() - this.checkedAt < CHECK_MS) return;
    await this.check();
  }

  private check() {
    return this.active ??= this.restore().finally(() => { this.active = undefined; });
  }

  private async restore() {
    this.checkedAt = performance.now();
    const born = await this.mark();
    if (this.born === undefined || born === this.born)
      return performance.now() - this.restoredAt < CHECK_MS;
    for (const { lane, name, config } of [...this.groups.values()]) {
      try {
        await this.run('e:create', { lane, name, config });
      } catch (error) {
        // Another client recreated it with settings of its own.
        if (!/already has/.test(String((error as Error)?.message))) throw error;
      }
    }
    this.born = await this.mark();
    this.restoredAt = performance.now();
    return true;
  }
}
