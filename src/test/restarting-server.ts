import diagnosticsChannel from "node:diagnostics_channel";
import net from "node:net";

import { isDocument, isString } from "../implementations/database/utils";

const LOOPBACK = "127.0.0.1";
const SOCKET_CHANNEL = "net.client.socket";

/**
 * When a command is sent on the connection the server left: as soon as Node reads its end, once Node
 * has finished its own side, or once the server has reset it and before Node reads that.
 */
export type CutMoment = "end" | "finish" | "reset";

/** Whether `chunk` holds the start of the command `name` on `collection`, as BSON writes it. */
function isCommand(chunk: Buffer, name: string, collection: string): boolean {
  return (
    chunk.includes(`\u0002${name}\0`, 0, "latin1") &&
    chunk.includes(`${collection}\0`, 0, "latin1")
  );
}

/**
 * A server that restarts: a relay in front of the one on `targetPort`, which can leave, with every
 * connection it holds, and come back on the same port.
 */
export class RestartingServer {
  public port = 0;
  private server?: net.Server;
  private lastPort?: number;
  private readonly accepted = new Set<net.Socket>();
  private readonly opened = new Set<net.Socket>();
  private readonly received: Buffer[] = [];

  private readonly track: diagnosticsChannel.ChannelListener = (message) => {
    const socket: unknown = isDocument(message) ? message.socket : undefined;
    if (socket instanceof net.Socket) {
      this.opened.add(socket);
    }
  };

  /** Relays to `targetPort`, and follows the connection that last carried a command on `collection`. */
  public constructor(
    private readonly targetPort: number,
    private readonly collection: string,
  ) {
    diagnosticsChannel.subscribe(SOCKET_CHANNEL, this.track);
  }

  /** Listens, on the port it had before it left. Does nothing while it listens. */
  public async start(): Promise<void> {
    if (this.server?.listening) {
      return;
    }
    const server = net.createServer({ allowHalfOpen: true }, (client) =>
      this.relay(client),
    );
    this.server = server;
    await new Promise<void>((resolve) =>
      server.listen(this.port, LOOPBACK, resolve),
    );
    const address = server.address();
    if (address === null || isString(address)) {
      throw new Error("The server listens on no TCP port");
    }
    this.port = address.port;
  }

  /** Leaves, and answers what `send` answers when it runs at `moment` on the followed connection. */
  public async leaveAndSend<T>(
    moment: CutMoment,
    send: () => Promise<T>,
  ): Promise<T> {
    const followed = [...this.opened].find(
      (socket) =>
        socket.remotePort === this.port && socket.localPort === this.lastPort,
    );
    if (!followed) {
      throw new Error(`No connection carried a command on ${this.collection}`);
    }
    this.received.length = 0;
    if (moment === "reset") {
      this.resetAtNextWrite(followed);
      return send();
    }
    const sent = new Promise<T>((resolve, reject) => {
      followed.once(moment, () => void send().then(resolve, reject));
    });
    this.leave((socket) => socket.end());
    return sent;
  }

  /** How many times the command `name` on the collection arrived since the server left. */
  public arrivals(name: string): number {
    return this.received.filter((chunk) =>
      isCommand(chunk, name, this.collection),
    ).length;
  }

  public close(): void {
    diagnosticsChannel.unsubscribe(SOCKET_CHANNEL, this.track);
    this.leave((socket) => socket.destroy());
  }

  /** Resets every connection as `followed` is written to, so Node has no turn to read the reset before that write. */
  private resetAtNextWrite(followed: net.Socket): void {
    const write = followed.write.bind(followed);
    followed.write = (chunk: Uint8Array | string) => {
      followed.write = write;
      this.leave((socket) => socket.resetAndDestroy());
      return write(chunk);
    };
  }

  private leave(cut: (socket: net.Socket) => void): void {
    this.server?.close();
    for (const socket of this.accepted) {
      cut(socket);
    }
  }

  private relay(client: net.Socket): void {
    const upstream = net.connect(this.targetPort, LOOPBACK);
    this.accepted.add(client);
    client.on("data", (data) => {
      const chunk = Buffer.from(data);
      if (chunk.includes(this.collection)) {
        this.lastPort = client.remotePort;
      }
      this.received.push(chunk);
      upstream.write(chunk);
    });
    upstream.on("data", (chunk) => client.write(chunk));
    client.on("error", () => undefined);
    upstream.on("error", () => undefined);
    client.on("close", () => {
      this.accepted.delete(client);
      upstream.destroy();
    });
  }
}
