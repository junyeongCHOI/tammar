// Bundles the scripts, shortened, so that a client neither assembles them nor sends their comments.
import { createHash } from 'node:crypto'
import { writeFile } from 'node:fs/promises'
import { texts } from '../dist/lua.js'
import { minify } from './minify-lua.mjs'

const scripts = Object.fromEntries(Object.entries(texts).map(([name, full]) => {
  const text = minify(full)
  return [name, { text, sha: createHash('sha1').update(text).digest('hex') }]
}))
await writeFile(new URL('../dist/scripts.js', import.meta.url), 'export const scripts = ' + JSON.stringify(scripts) + '\n')
