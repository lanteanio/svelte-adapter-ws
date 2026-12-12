import type { Platform } from 'svelte-adapter-ws';
import { createCursor } from 'svelte-adapter-ws/plugins/cursor';
import type { WebSocket } from 'svelte-adapter-ws';

declare const socket: WebSocket<unknown>;
declare const platform: Platform;
const cursor = createCursor();
cursor.detach(socket, 'room');
cursor.detach(socket, 'room', platform);
// @ts-expect-error A third argument must satisfy the Platform contract.
cursor.detach(socket, 'room', 'invalid');
