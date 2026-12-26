import type { Abortable, MongoClientOptions } from "mongodb";
import { Connection, type WireCommand } from "mongodb/lib/cmap/connection";

const CLOSE = "close";

/**
 * A connection whose write settles when it closes, with the network error that closed it.
 *
 * The driver waits for the socket to drain after a write it did not take whole. On a socket the
 * server has ended or reset, that wait rejects with the plain socket error, which the driver does
 * not retry, or never settles when the socket is already destroyed. With the network error, the
 * driver retries a read, and a write it can repeat safely, under its own rules.
 */
class SettlingConnection extends Connection {
  protected override async writeCommand(
    command: WireCommand,
    options: Abortable,
  ): Promise<void> {
    let onClose: () => void = () => undefined;
    const closed = new Promise<never>((_resolve, reject) => {
      onClose = () => reject(this.error);
      this.once(CLOSE, onClose);
    });
    try {
      await Promise.race([super.writeCommand(command, options), closed]);
    } finally {
      this.off(CLOSE, onClose);
    }
  }
}

/** `options` with the one, internal to the driver, that opens each connection as a {@link SettlingConnection}. */
export function WithSettlingConnections(
  options?: MongoClientOptions,
): MongoClientOptions {
  const internal = { connectionType: SettlingConnection, ...options };
  return internal;
}
