import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import { WebSocketServer } from 'ws';
import { redisPublish, redisSubscribe } from './connection.js';

const PORT = process.env.PORT ?? 9000;
const REDIS_CHANNEL = 'ws-messages';

const httpServer = http.createServer(async (req, res) => {
  const indexFile = await fs.readFile(path.resolve('./index.html'), 'utf-8')
  res.setHeader('Content-Type', 'text/html')
  return res.end(indexFile)
});

const wsServer = new WebSocketServer({ server: httpServer });

// Subscribe to the Redis channel and broadcast messages to connected clients
await redisSubscribe.subscribe(REDIS_CHANNEL);
redisSubscribe.on('message', (channel, message) => {
  if (channel === REDIS_CHANNEL) {
  console.log(`Received message from Redis: ${message}`);
    // Broadcast the message to all connected clients
    wsServer.clients.forEach((client) => {
        client.send(message.toString());
    });
  }
});

wsServer.on('connection', (websocket) => {
  console.log('Client connected');

  websocket.on('message', async (data) => {
    console.log(`WebSocket Message: ${data.toString()}`)

    // Relay the message to the broker (Redis)
    await redisPublish.publish(REDIS_CHANNEL, data.toString());
    console.log(`Relaying message to Redis: ${data.toString()}`);
  });
});

httpServer.listen(PORT, () => {
  console.log(`Server is running on http://localhost:${PORT}`);
});