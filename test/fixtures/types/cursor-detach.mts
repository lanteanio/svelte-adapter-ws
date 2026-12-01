import type { Platform } from 'svelte-adapter-ws';
import { createCursor } from 'svelte-adapter-ws/plugins/cursor';

declare const socket: object;
declare const platform: Platform;
const cursor = createCursor();
cursor.detach(socket, 'room');
cursor.detach(socket, 'room', platform);
// @ts-expect-error A third argument must satisfy the Platform contract.
cursor.detach(socket, 'room', 'invalid');
