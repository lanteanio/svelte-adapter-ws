import { setTimer, clearTimer } from './client-runtime.js';

const MAX_PROVIDER_DELAY_MS = 300_000;
const MAX_IMMEDIATE_REFETCHES = 3;
const PROVIDER_TIMEOUT_MS = 15_000;
const INVALID_RESULT_DIAG = 'invalid url provider result';
const UNAVAILABLE_DIAG = 'url provider unavailable';

/**
 * Validate `connect()` options before reading or mutating the singleton.
 * @param {import('./client.js').ConnectOptions} options
 */
export function validateConnectOptions(options) {
	/** @param {string} msg */
	const bad = (msg) => { throw new TypeError(msg); };
	if (options === null || typeof options !== 'object') bad('connect options must be an object');
	const { url, resolveUrl, refreshOnUnauthorized = false } = options;
	if (resolveUrl !== undefined && typeof resolveUrl !== 'function') bad('resolveUrl must be a function');
	if (url !== undefined && resolveUrl !== undefined) bad('connect: url and resolveUrl cannot both be set');
	if (typeof refreshOnUnauthorized !== 'boolean') bad('refreshOnUnauthorized must be a boolean');
	if (refreshOnUnauthorized && !resolveUrl) bad('refreshOnUnauthorized requires resolveUrl');
}

/**
 * Normalize a `resolveUrl` return value into `[status, valueOrDelay, diagnostic]`.
 * Wraps every property access so proxies and throwing getters degrade cleanly to
 * `unavailable` without leaking credentials or causing an unhandled rejection.
 * @param {unknown} raw
 * @returns {['ok' | 'refetch' | 'unavailable' | 'terminal', any, string]}
 */
function normalizeResolveResult(raw) {
	try {
		let target = typeof raw === 'string' ? raw : null;
		if (raw !== null && typeof raw === 'object') {
			const r = /** @type {any} */ (raw);
			const s = r.status;
			if (s === 'ok') target = r.url;
			else if (s === 'refetch' || s === 'unavailable') {
				const ms = s === 'refetch' ? r.delayMs : r.retryAfterMs;
				const delay = typeof ms === 'number' && Number.isFinite(ms) && ms >= 0 ? Math.min(ms, MAX_PROVIDER_DELAY_MS) : null;
				return [s, delay, s === 'refetch' ? 'url refetch required' : UNAVAILABLE_DIAG];
			} else if (s === 'terminal') {
				const reason = r.reason;
				return [s, null, typeof reason === 'string' ? reason : 'url provider terminal'];
			} else {
				return ['unavailable', null, INVALID_RESULT_DIAG];
			}
		}
		if (typeof target === 'string' && !/[#\x00-\x1f\x7f]/.test(target)) {
			try {
				const { protocol } = new URL(target);
				if (protocol === 'ws:' || protocol === 'wss:') return ['ok', target, ''];
			} catch {}
		}
		return ['unavailable', null, 'invalid connection url'];
	} catch {
		return ['unavailable', null, INVALID_RESULT_DIAG];
	}
}

/**
 * Build a `url-provider` failure payload matching `docs/messages.v1.json`.
 * @param {'refetch' | 'unavailable' | 'terminal'} status
 * @param {string} diag
 */
function providerFailure(status, diag) {
	return {
		kind: 'url-provider',
		class: status === 'terminal' ? 'TERMINAL' : 'RETRY',
		status,
		diagnosticReason: diag,
		reason: diag
	};
}

/**
 * Build a per-attempt URL resolver wired only by an explicit connector with
 * `resolveUrl`; entries that never open a connection tree-shake this path away.
 * @param {import('./client.js').ResolveUrlProvider} resolveUrl
 */
export function createUrlResolver(resolveUrl) {
	let refetchStreak = 0;
	return {
		reset() { refetchStreak = 0; },
		fail() { return providerFailure('unavailable', 'socket open failed'); },
		/**
		 * @param {number} attempt
		 * @param {number} lastCloseCode
		 * @param {string} lastCloseReason
		 * @param {boolean} debug
		 * @param {(handle: { abort: () => void }) => void} setHandle
		 * @param {(urlOrFail: any, terminal?: boolean, floorMs?: number, refetchDelayMs?: number) => void} done
		 */
		run(attempt, lastCloseCode, lastCloseReason, debug, setHandle, done) {
			const abort = typeof AbortController === 'function' ? new AbortController() : null;
			let settled = false;
			/** @param {['ok' | 'refetch' | 'unavailable' | 'terminal', any, string]} res */
			const finish = (res) => {
				if (settled) return;
				settled = true;
				clearTimer(timer);
				const [status, val, diag] = res;
				if (status === 'ok') {
					done(val);
					return;
				}
				if (debug) console.warn('[ws] url provider ' + status);
				const terminal = status === 'terminal';
				if (!terminal && status === 'refetch' && val !== null && refetchStreak < MAX_IMMEDIATE_REFETCHES) {
					refetchStreak++;
					done(providerFailure(status, diag), false, undefined, val);
				} else {
					done(providerFailure(status, diag), terminal, val || 0);
				}
			};
			/** @param {string} diag */
			const fail = (diag) => finish(['unavailable', null, diag]);
			const timer = setTimer(() => {
				if (settled) return;
				abort?.abort();
				if (!settled) fail('url provider timed out');
			}, PROVIDER_TIMEOUT_MS);
			setHandle({
				abort() {
					settled = true;
					clearTimer(timer);
					abort?.abort();
				}
			});
			try {
				Promise.resolve(resolveUrl({
					attempt,
					signal: abort ? abort.signal : /** @type {any} */ ({ aborted: false }),
					lastCloseCode,
					lastCloseReason
				})).then(
					(raw) => finish(normalizeResolveResult(raw)),
					() => fail(UNAVAILABLE_DIAG)
				);
			} catch {
				Promise.resolve().then(() => fail(UNAVAILABLE_DIAG));
			}
		}
	};
}
