import { Queue as BaseQueue, type EventBlock, type EventReadOptions, type LaneId } from './index.js';
export * from './index.js';

export interface DrainOptions extends EventReadOptions {
  limit?: number;
  signal?: AbortSignal;
}

type Handler = (blocks: readonly EventBlock[]) => void | PromiseLike<void>;

export class Queue extends BaseQueue {
  [Symbol.asyncDispose]() {
    return this.close();
  }

  /** Process one batch at a time until empty or aborted. Only successful batches are acknowledged. */
  async drainEventBlocks(lane: LaneId, group: string, handle: Handler, options: DrainOptions = {}) {
    if (this.closing) throw new Error('Queue closed');
    if (typeof handle !== 'function') throw new TypeError('Expected a block handler');
    return this.track(this.consumeUntilEmpty(lane, group, handle, options));
  }

  private async consumeUntilEmpty(lane: LaneId, group: string, handle: Handler, options: DrainOptions) {
    const { limit = 512, signal, ...read } = options;
    let previous: EventBlock[] = [];
    let total = 0, expected = 0;
    for (;;) {
      const stop = signal?.aborted || this.closing;
      const { acknowledged, blocks } = stop
        ? { acknowledged: expected ? await this.ackEventBlocks(lane, group, previous) : 0, blocks: [] }
        : await this.turnEventBlocks(lane, group, previous, limit, read);
      if (acknowledged !== expected) throw new Error('One or more event ACKs were rejected');
      total += acknowledged;
      if (!blocks.length) return total;
      previous = blocks;
      expected = 0;
      for (const block of blocks) expected += block.count;
      await handle(Object.freeze(blocks));
    }
  }
}
