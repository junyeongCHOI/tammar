import { setTimeout as sleep } from 'node:timers/promises'

// The integration runner and its Valkey server share the container clock.
export async function waitUntil(deadline) {
  for (let left; (left = deadline - Date.now()) > 0;) await sleep(left)
}
