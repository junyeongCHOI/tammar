import { createHash } from 'node:crypto';
import { texts } from './lua.js';

// The build replaces this module with the same scripts, shortened (scripts/build-lua.mjs).
export const scripts = Object.fromEntries(Object.entries(texts).map(([name, text]) =>
  [name, { text, sha: createHash('sha1').update(text).digest('hex') }])) as Record<keyof typeof texts, { text: string; sha: string }>;
