import { readFile, writeFile } from 'node:fs/promises'
import { sdkScripts } from '../dist/engine.js'

const check = process.argv.includes('--check')
for (const [name, text] of Object.entries(sdkScripts)) {
  const path = new URL(`../sdk/internal/protocol/${name}.lua`, import.meta.url)
  if (!check) await writeFile(path, text)
  else if (await readFile(path, 'utf8') !== text)
    throw new Error(`Run npm run sdk:sync to update ${name}.lua`)
}
