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
