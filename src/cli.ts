#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { BuildCache, QuotaExceededError } from './cache.js';

interface ParsedArgs {
  command: string;
  cacheDir: string;
  quotaBytes: number;
  rest: string[];
}

function parseArgs(argv: string[]): ParsedArgs {
  const args = argv.slice(2);
  const command = args.shift() ?? 'help';
  let cacheDir = process.env.BUILD_CACHE_DIR ?? './cache-data';
  let quotaBytes = Number(process.env.BUILD_CACHE_QUOTA ?? 256 * 1024 * 1024);
  const rest: string[] = [];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--dir' || args[i] === '-d') cacheDir = args[++i];
    else if (args[i] === '--quota' || args[i] === '-q') quotaBytes = Number(args[++i]);
    else rest.push(args[i]);
  }
  return { command, cacheDir: path.resolve(cacheDir), quotaBytes, rest };
}

function printHelp(): void {
  process.stdout.write(
    [
      'Local incremental build cache',
      '',
      'Usage: cli.js <command> [--dir DIR] [--quota BYTES] [args...]',
      '',
      'Commands:',
      '  put <key> <file>             Publish one body from a file (use - for stdin)',
      '  get <key> <outFile>          Read one body (use - for stdout)',
      '  batch-put <k=f> [k=f ...]    Publish several bodies atomically',
      '  batch-get <key> [key ...]    Read several bodies atomically (hash check only)',
      '  info                         Show committed state and disk usage',
      '  help                         This text',
      '',
      'Environment: BUILD_CACHE_DIR, BUILD_CACHE_QUOTA',
      '',
    ].join('\n'),
  );
}

async function main(): Promise<number> {
  const parsed = parseArgs(process.argv);
  const cache = await BuildCache.open({
    cacheDir: parsed.cacheDir,
    quotaBytes: parsed.quotaBytes,
  });
  try {
    switch (parsed.command) {
      case 'put': {
        const [key, file] = parsed.rest;
        if (!key || !file) throw new Error('usage: put <key> <file|->');
        const data = file === '-' ? await readStdin() : await readFile(file);
        const result = await cache.publishBatch([{ key, data }]);
        process.stdout.write(
          `published key=${key} stateId=${result.stateId} bytes=${data.length}\n`,
        );
        return 0;
      }
      case 'get': {
        const [key, outFile] = parsed.rest;
        if (!key) throw new Error('usage: get <key> <outFile|->');
        const data = await cache.read(key);
        if (!data) {
          process.stderr.write(`MISS key=${key}\n`);
          return 2;
        }
        if (outFile && outFile !== '-') {
          const { writeFile } = await import('node:fs/promises');
          await writeFile(outFile, data);
          process.stdout.write(`hit key=${key} bytes=${data.length} -> ${outFile}\n`);
        } else {
          process.stdout.write(data);
        }
        return 0;
      }
      case 'batch-put': {
        if (parsed.rest.length === 0) throw new Error('usage: batch-put <key=file ...>');
        const items = [];
        for (const spec of parsed.rest) {
          const eq = spec.indexOf('=');
          if (eq <= 0) throw new Error(`bad spec (expected key=file): ${spec}`);
          const key = spec.slice(0, eq);
          const file = spec.slice(eq + 1);
          const data = file === '-' ? await readStdin() : await readFile(file);
          items.push({ key, data });
        }
        const result = await cache.publishBatch(items);
        process.stdout.write(
          `batch published keys=${items.length} stateId=${result.stateId} ` +
            `new=${result.newKeys.length} overwritten=${result.overwrittenKeys.length} ` +
            `evicted=${result.evictedKeys.length} committedBytes=${result.committedBytes}\n`,
        );
        return 0;
      }
      case 'batch-get': {
        if (parsed.rest.length === 0) throw new Error('usage: batch-get <key ...>');
        const result = await cache.readBatch(parsed.rest);
        if (!result.hit) {
          process.stdout.write(
            `BATCH MISS retryable=${result.retryable} missing=[${result.missingKeys.join(',')}] ` +
              `corrupt=[${result.corruptKeys.join(',')}] changed=[${result.changedKeys.join(',')}]\n`,
          );
          return 2;
        }
        for (const item of result.items) {
          process.stdout.write(
            `hit key=${item.key} bytes=${item.size} sha256=${item.hash}\n`,
          );
        }
        return 0;
      }
      case 'info': {
        const { directoryFileBytes } = await import('./fsutil.js');
        const state = cache.snapshot();
        const disk = directoryFileBytes(parsed.cacheDir);
        process.stdout.write(
          [
            `cacheDir:        ${parsed.cacheDir}`,
            `quotaBytes:      ${parsed.quotaBytes}`,
            `stateId:         ${state.stateId}`,
            `entryCount:      ${Object.keys(state.entries).length}`,
            `committedBytes:  ${state.totalBytes}`,
            `diskBytes:       ${disk} (all files incl. temp/log)`,
            `bound4q1m:       ${parsed.quotaBytes * 4 + 1024 * 1024}`,
            'entries:',
            ...Object.values(state.entries)
              .sort((a, b) => a.key.localeCompare(b.key))
              .map(
                (e) =>
                  `  - ${e.key} size=${e.size} reads=${e.readCount} lastReadAt=${e.lastReadAt} hash=${e.hash.slice(0, 12)}…`,
              ),
            '',
          ].join('\n'),
        );
        return 0;
      }
      case 'help':
      case '--help':
      case '-h':
        printHelp();
        return 0;
      default:
        process.stderr.write(`unknown command: ${parsed.command}\n`);
        printHelp();
        return 1;
    }
  } catch (err) {
    if (err instanceof QuotaExceededError) {
      process.stderr.write(`REJECTED: ${err.message}\n`);
      return 3;
    }
    throw err;
  } finally {
    cache.close();
  }
}

async function readStdin(): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks);
}

main().then(
  (code) => process.exit(code),
  (err) => {
    process.stderr.write(`error: ${(err as Error).stack ?? String(err)}\n`);
    process.exit(1);
  },
);
