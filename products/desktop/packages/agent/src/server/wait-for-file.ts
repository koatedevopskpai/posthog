import { access, watch } from "node:fs";
import { basename, dirname } from "node:path";

export interface WaitForFileOptions {
  timeoutMs: number;
  fallbackPollMs?: number;
}

export interface WaitForFileResult {
  waitedMs: number;
  timedOut: boolean;
}

/** Wait for a sentinel via filesystem notification, with polling as a fallback. */
export async function waitForFile(
  path: string,
  { timeoutMs, fallbackPollMs = 100 }: WaitForFileOptions,
): Promise<WaitForFileResult> {
  const startedAt = performance.now();
  if (await exists(path)) return { waitedMs: 0, timedOut: false };

  return await new Promise<WaitForFileResult>((resolve) => {
    let settled = false;
    let watcher: ReturnType<typeof watch> | undefined;

    const finish = (timedOut: boolean): void => {
      if (settled) return;
      settled = true;
      watcher?.close();
      clearInterval(poll);
      clearTimeout(timeout);
      resolve({
        waitedMs: Math.max(0, Math.round(performance.now() - startedAt)),
        timedOut,
      });
    };

    const check = (): void => {
      void exists(path).then((present) => {
        if (present) finish(false);
      });
    };

    const poll = setInterval(check, fallbackPollMs);
    const timeout = setTimeout(() => finish(true), timeoutMs);

    try {
      watcher = watch(dirname(path), (_event, filename) => {
        if (!filename || filename.toString() === basename(path)) check();
      });
      watcher.on("error", () => {
        watcher?.close();
        watcher = undefined;
      });
    } catch {
      // Some mounted filesystems do not support watch. The interval remains.
    }

    // Close the check-to-subscribe race.
    check();
  });
}

async function exists(path: string): Promise<boolean> {
  return await new Promise<boolean>((resolve) => {
    access(path, (error) => resolve(!error));
  });
}
