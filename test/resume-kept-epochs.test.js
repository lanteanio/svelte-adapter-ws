import { expect, it } from 'vitest';
import { WS_SUBSCRIPTIONS } from '../src/runtime/utils/ws-symbols.js';
import { authorizeResumeTopics, takeDeferredRecover } from '../src/runtime/utils/resume-authorization.js';

it('keeps only valid offsets on a protected topic until subscribe consumes them', () => {
	const ud = { [WS_SUBSCRIPTIONS]: new Set() };
	const kept = authorizeResumeTopics({
		ud,
		seqs: { 'kept:max': Number.MAX_SAFE_INTEGER, constructor: 8, valid: 0 },
		epochs: { 'kept:max': '8', constructor: 9.5, valid: 2 },
		allowNonAscii: false,
		allowSystem: false,
		authorizationInForce: true
	});
	expect(kept).toMatchObject({ seqs: {}, epochs: {}, refused: [] });
	expect(takeDeferredRecover(ud, 'kept:max')).toEqual({ offset: Number.MAX_SAFE_INTEGER, epoch: undefined });
	expect(takeDeferredRecover(ud, 'constructor')).toEqual({ offset: 8, epoch: undefined });
	expect(takeDeferredRecover(ud, 'valid')).toEqual({ offset: 0, epoch: 2 });
	for (const topic of ['kept:max', 'constructor', 'valid']) expect(takeDeferredRecover(ud, topic)).toBeUndefined();
});
