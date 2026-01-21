#!/usr/bin/env bun

import { $ } from "bun"
import { mkdtemp, rm } from "fs/promises"
import os from "os"
import path from "path"
import { fileURLToPath } from "url"

const rootDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..")
const opencodeDir = path.join(rootDir, "packages/opencode")
const snapshotPath = path.join(rootDir, "packages/sdk/openapi.json")

async function main() {
  const snapshotFile = Bun.file(snapshotPath)
  if (!(await snapshotFile.exists())) {
    console.error(`OpenAPI snapshot not found at ${snapshotPath}`)
    console.error("Create it with: bun dev generate > ../sdk/openapi.json (from packages/opencode)")
    process.exit(1)
  }

  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "opencode-openapi-"))
  const tmpPath = path.join(tmpDir, "openapi.json")

  try {
    const generated = await $`bun dev generate`.cwd(opencodeDir).text()
    await Bun.write(tmpPath, generated)

    const snapshot = await snapshotFile.text()
    if (snapshot === generated) {
      console.log("OpenAPI snapshot matches.")
      return
    }

    console.error("OpenAPI snapshot drift detected.")
    try {
      await $`git diff --no-index -- ${snapshotPath} ${tmpPath}`
    } catch {
      // git diff exits with 1 when differences exist
    }
    console.error("Update the snapshot with: bun dev generate > ../sdk/openapi.json (from packages/opencode)")
    process.exitCode = 1
  } finally {
    await rm(tmpDir, { recursive: true, force: true })
  }
}

await main()
