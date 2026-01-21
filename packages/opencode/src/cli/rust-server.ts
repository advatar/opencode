import path from "path"
import os from "os"
import { unlink } from "fs/promises"
import { fileURLToPath } from "url"
import { Flag } from "@/flag/flag"
import type { NetworkOptions } from "./network"

export type RustServerHandle = {
  url: string
  hostname: string
  port: number
  stop: () => Promise<void>
}

type StartOptions = Pick<NetworkOptions, "hostname" | "port"> & { cors?: string | string[] }

const STARTUP_TIMEOUT_MS = 120_000

function repoRoot() {
  const here = path.dirname(fileURLToPath(import.meta.url))
  return path.resolve(here, "../../../..")
}

function rustManifestPath() {
  return path.join(repoRoot(), "packages", "opencode-rs", "Cargo.toml")
}

function makePortFile() {
  const name = `opencode-rs-port-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`
  return path.join(os.tmpdir(), name)
}

async function waitForPortFile(portFile: string, timeoutMs: number) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const text = await Bun.file(portFile)
      .text()
      .catch(() => undefined)
    if (text) {
      const port = Number(text.trim())
      if (Number.isInteger(port) && port > 0) {
        await unlink(portFile).catch(() => {})
        return port
      }
    }
    await Bun.sleep(50)
  }
  await unlink(portFile).catch(() => {})
  return undefined
}

async function spawnRustServer(opts: StartOptions): Promise<RustServerHandle> {
  const portFile = makePortFile()
  const env = {
    ...process.env,
    OPENCODE_RUST_PORT_FILE: portFile,
  }
  const corsList = Array.isArray(opts.cors) ? opts.cors : opts.cors ? [opts.cors] : []
  const corsArgs = corsList.flatMap((value) => ["--cors", value])
  let cmd: string[]
  if (Flag.OPENCODE_RUST_SERVER_BIN) {
    const binPath = path.resolve(Flag.OPENCODE_RUST_SERVER_BIN)
    const exists = await Bun.file(binPath).exists()
    if (!exists) {
      throw new Error(`Rust server binary not found: ${binPath}`)
    }
    cmd = [binPath, "--hostname", opts.hostname, "--port", String(opts.port), ...corsArgs]
  } else {
    const cargo = Bun.which("cargo")
    if (!cargo) {
      throw new Error("cargo not found; set OPENCODE_RUST_SERVER_BIN to a built server binary")
    }
    cmd = [
      cargo,
      "run",
      "--manifest-path",
      rustManifestPath(),
      "--",
      "--hostname",
      opts.hostname,
      "--port",
      String(opts.port),
      ...corsArgs,
    ]
  }

  const proc = Bun.spawn({
    cmd,
    cwd: process.cwd(),
    env,
    stdin: "ignore",
    stdout: "inherit",
    stderr: "inherit",
  })

  const port = await Promise.race([
    waitForPortFile(portFile, STARTUP_TIMEOUT_MS),
    proc.exited.then(() => undefined),
  ])

  if (!port) {
    const exitCode = await proc.exited.catch(() => undefined)
    throw new Error(`Rust server failed to start${exitCode !== undefined ? ` (exit code ${exitCode})` : ""}`)
  }

  const hostname = opts.hostname
  const url = `http://${hostname}:${port}`
  return {
    url,
    hostname,
    port,
    stop: async () => {
      proc.kill("SIGTERM")
      await proc.exited.catch(() => {})
    },
  }
}

export async function startRustServer(opts: StartOptions): Promise<RustServerHandle> {
  const primaryPort = opts.port === 0 ? 4096 : opts.port
  try {
    return await spawnRustServer({ ...opts, port: primaryPort })
  } catch (error) {
    if (opts.port === 0) {
      return await spawnRustServer({ ...opts, port: 0 })
    }
    throw error
  }
}
