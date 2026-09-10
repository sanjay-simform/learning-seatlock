// Attaches the Redis adapter so Socket.io rooms broadcast across every
// realtime-gateway replica, not just the process that holds a given connection.
// See .claude/rules/decisions.md #15.

import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import { createRedisClient } from '@seatlock/messaging';
import type { ServerOptions } from 'socket.io';

export class RedisIoAdapter extends IoAdapter {
  override createIOServer(port: number, options?: ServerOptions) {
    const server = super.createIOServer(port, options);
    const pubClient = createRedisClient();
    const subClient = pubClient.duplicate();
    server.adapter(createAdapter(pubClient, subClient));
    return server;
  }
}
