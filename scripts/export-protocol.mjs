import { readFile, writeFile } from 'node:fs/promises'
import { scripts } from '../dist/scripts.js'
import { minify } from './minify-lua.mjs'

const check = process.argv.includes('--check')
const files = new Map(['events', 'legacy', 'sharded', 'sharded-legacy', 'offer', 'turn', 'fanout', 'membership']
  .map(name => [name, scripts[name].text]))
// Only the native SDKs run the planner in a script.
files.set('planner', minify(await readFile(new URL('../sdk/planner.lua', import.meta.url), 'utf8')))
for (const [name, text] of files) {
  const path = new URL(`../sdk/internal/protocol/${name}.lua`, import.meta.url)
  if (!check) await writeFile(path, text)
  else if (await readFile(path, 'utf8') !== text)
    throw new Error(`Run npm run sdk:sync to update ${name}.lua`)
}
