declare const process: { env: Record<string, string | undefined> };

declare module "node:child_process" {
  interface DetachedChild {
    unref(): void;
  }
  export function spawn(command: string, args?: string[], options?: {
    cwd?: string;
    detached?: boolean;
    stdio?: "ignore" | "pipe" | "inherit";
  }): DetachedChild;
}

declare module "node:test" {
  export function test(name: string, handler: () => void | Promise<void>): void;
}

declare module "node:assert/strict" {
  export const strict: {
    equal(actual: unknown, expected: unknown): void;
    deepEqual(actual: unknown, expected: unknown): void;
  };
}

declare module "node:assert" {
  export const strict: {
    equal(actual: unknown, expected: unknown): void;
    deepEqual(actual: unknown, expected: unknown): void;
  };
}
