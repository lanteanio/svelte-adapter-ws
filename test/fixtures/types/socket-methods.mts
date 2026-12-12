import type { WebSocket } from 'svelte-adapter-ws';
import type { MiddlewareContext } from 'svelte-adapter-ws/plugins/middleware';
import type { GroupMember } from 'svelte-adapter-ws/plugins/groups';
import { createRateLimit } from 'svelte-adapter-ws/plugins/ratelimit';
import { createTestServer, type TestServerOptions } from 'svelte-adapter-ws/testing';

type User = { userId: string };
declare const middleware: MiddlewareContext;
declare const member: GroupMember;
middleware.ws.getUserData();
member.ws.getUserData();
createRateLimit<User>({ points: 2, interval: 1000, keyBy: ws => ws.getUserData().userId });
const options: TestServerOptions<User> = {};
options.handler = {
	open(ws) {
		const socket: WebSocket<User> = ws.cork(() => ws.ping());
		const bytes = new DataView(new SharedArrayBuffer(4));
		socket.ping(bytes);
		const member: boolean = socket.isSubscribed(bytes);
		const removed: boolean = socket.unsubscribe(bytes.buffer);
		socket.unsubscribe(new TextEncoder().encode('room'));
		// @ts-expect-error Topic lookups require a string or byte source.
		socket.isSubscribed(42);
		socket.sendFirstFragment(bytes, true);
		socket.sendFragment(new Uint16Array(3));
		socket.sendLastFragment(bytes.buffer);
		socket.publish('room', bytes, true);
		socket.send(bytes, true);
		const id: string = socket.getUserData().userId;
		const port: number = socket.getRemotePort();
		// @ts-expect-error The user type is preserved through cork.
		socket.getUserData().missing;
		// @ts-expect-error A number is not a WebSocket payload.
		socket.sendFragment(42);
	}
};
await createTestServer<User>(options);
