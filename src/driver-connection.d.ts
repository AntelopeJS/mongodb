declare module "mongodb/lib/cmap/connection" {
  import type { EventEmitter } from "node:events";
  import type { Abortable } from "mongodb";

  /** One command, ready to be written to a socket. */
  export interface WireCommand {
    requestId: number;
  }

  /** The parts of the driver's connection that `SettlingConnection` uses; the driver publishes no type for it. */
  export class Connection extends EventEmitter {
    /** The error that closed the connection, set before it emits `close`. */
    protected error: Error | null;
    /** Writes one command to the socket, and resolves once the socket has taken it whole. */
    protected writeCommand(
      command: WireCommand,
      options: Abortable,
    ): Promise<void>;
  }
}
