import crypto from "node:crypto";

import { InProbe } from "./probe-sockets";

/** The most SCRAM iterations a probe derives a password with, as `pg` allows. */
export const SCRAM_ITERATION_LIMIT = 100_000;

/** A server asked a probe to derive the password with more than {@link SCRAM_ITERATION_LIMIT} iterations. */
export class ScramIterationLimit extends Error {
  constructor(iterations: number) {
    super(
      `The server asks to derive the password with ${iterations} SCRAM iterations, and the probe derives at most ${SCRAM_ITERATION_LIMIT}.`,
    );
  }
}

let limited = false;

type DeriveParams = Parameters<typeof crypto.webcrypto.subtle.deriveBits>[0];

/**
 * Bounds the SCRAM key derivation of the probes' clients. The driver derives with
 * `crypto.subtle.deriveBits`, with the iteration count the server sends and no upper bound, so a
 * hostile server keeps the probing machine's thread pool busy for minutes, out of reach of
 * `timeoutMs` and `signal`. Inside a probe, a count above {@link SCRAM_ITERATION_LIMIT} rejects
 * with {@link ScramIterationLimit}; everywhere else in the process, `deriveBits` is unchanged.
 */
export function LimitScramIterations(): void {
  if (limited) {
    return;
  }
  limited = true;
  const { subtle } = crypto.webcrypto;
  const derive = subtle.deriveBits.bind(subtle);
  const bounded = async (
    algorithm: DeriveParams,
    baseKey: Parameters<typeof derive>[1],
    length: number,
  ): Promise<ArrayBuffer> => {
    if (
      InProbe() &&
      "iterations" in algorithm &&
      algorithm.iterations > SCRAM_ITERATION_LIMIT
    ) {
      throw new ScramIterationLimit(algorithm.iterations);
    }
    return derive(algorithm, baseKey, length);
  };
  Object.defineProperty(subtle, "deriveBits", { value: bounded });
}
