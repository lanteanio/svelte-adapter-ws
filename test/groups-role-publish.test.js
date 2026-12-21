// A publish filtered to a role checks the event name, the payload and
// platform.send before it looks for members of that role, so a bad publish
// throws even when nobody holds the role yet.

import { expect, it } from 'vitest';
import { createGroup } from '../src/plugins/groups/server.js';
import { mockPlatform, mockWs } from './_helpers.js';

it('validates a role publish before looking for members of that role', () => {
	const group = createGroup('lobby');
	const platform = mockPlatform();
	group.join(mockWs(), platform, 'member');
	expect(() => group.publish({ publish() {} }, 'chat', { a: 1 }, 'admin')).toThrow('platform.send must be a function');
	expect(() => group.publish(platform, 42, { a: 1 }, 'admin')).toThrow('event must be a string');
	expect(() => group.publish(platform, 'chat', { a: 1n }, 'admin')).toThrow(TypeError);
	expect(() => group.publish(platform, 'chat', { a: 1 }, 'admin')).not.toThrow();
});

it('continues a role publish after a recipient send fails', () => {
	const group = createGroup('lobby');
	const platform = mockPlatform();
	const first = mockWs();
	const second = mockWs();
	group.join(first, platform, 'admin');
	group.join(second, platform, 'admin');
	platform.reset();
	const send = platform.send;
	platform.send = (ws, ...args) => {
		if (ws === first) throw new Error('socket closed');
		return send(ws, ...args);
	};
	expect(() => group.publish(platform, 'chat', { text: 'hello' }, 'admin')).not.toThrow();
	expect(platform.sent.map(entry => entry.ws)).toEqual([second]);
	expect(platform.sent[0].data).toEqual({ text: 'hello' });
});
