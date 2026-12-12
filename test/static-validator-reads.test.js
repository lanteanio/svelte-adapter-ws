import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { handleRequest } from '../src/runtime/handler/request.js';
import { cacheDir } from '../src/runtime/handler/static-assets.js';
import { staticCache } from '../src/runtime/handler/state.js';

// Exercise the real asset cache, request dispatch and conditional response
// with both values of the build option. No network listener is needed.
vi.mock('../src/runtime/manifest-bridge.js', () => ({
	base: '', appPath: '_app', prerendered: new Set(['/about us'])
}));
vi.mock('../src/runtime/handler/state.js', () => ({
	counters: { inFlightCount: 0, httpRequestHook: null }, staticCache: new Map(), decodeCache: new Map(), prerenderedDirStyle: new Set()
}));
vi.mock('../src/runtime/handler/config.js', () => ({ ADMIN_PATH: false }));
vi.hoisted(() => {
	vi.stubGlobal('HEALTH_CHECK_PATH', false);
	vi.stubGlobal('READINESS_CHECK_PATH', false);
});
vi.mock('../src/runtime/handler/http-helpers.js', () => ({
	ALLOWED_METHODS: new Set(['GET', 'HEAD']),
	servePipelined: (req, res, serve) => serve(req, res),
	acceptsRequestLine: () => true,
	missesHost: () => false,
	onExchangeClosed: (_req, res, closed) => { res.closed = closed; },
	scanRawFraming: () => null,
	wireValue: value => value
}));
vi.mock('../src/runtime/handler/canonical-host.js', () => ({ canonicalRedirectEnabled: false }));
vi.mock('../src/runtime/handler/admin.js', () => ({ adminMounted: false }));
vi.mock('../src/runtime/handler/read-turn.js', () => ({ releaseHttpReadIfFull() {} }));
vi.mock('../src/runtime/handler/lifecycle.js', () => ({ requestDone() {} }));
vi.mock('../src/runtime/handler/ssr.js', () => ({}));
const tracing = vi.hoisted(() => ({ enabled: false }));
vi.mock('../src/runtime/tracing.js', () => ({
	get tracingEnabled() { return tracing.enabled; },
	traceOperation: (_name, _opts, run) => run(),
	extractTraceContext: () => undefined
}));

const modified = 'Thu, 02 Jan 2020 03:04:05 GMT';

function request(url, method, headers) {
	const reads = [];
	const res = {
		headers: {},
		writeHead(status, flat) {
			this.status = status;
			if (Array.isArray(flat)) {
				for (let i = 0; i < flat.length; i += 2) this.headers[flat[i]] = flat[i + 1];
			} else Object.assign(this.headers, flat);
		},
		end(body) { this.body = body; this.writableFinished = true; this.closed(); }
	};
	handleRequest({
		method: method.toUpperCase(), url,
		headers: new Proxy(headers, {
			get(target, key) {
				if (key === 'if-modified-since' || key === 'if-unmodified-since') reads.push(key);
				return target[key];
			}
		})
	}, res);
	return { ...res, reads };
}

afterEach(() => {
	staticCache.clear();
	vi.unstubAllGlobals();
});

describe.each([false, true])('staticLastModified=%s', dates => {
	it.each([false, true])('reads date validators only when enabled, tracing=%s', traced => {
		tracing.enabled = traced;
		vi.stubGlobal('HEALTH_CHECK_PATH', false);
		vi.stubGlobal('READINESS_CHECK_PATH', false);
		vi.stubGlobal('STATIC_LAST_MODIFIED', dates);
		vi.stubGlobal('STATIC_DOTFILES', false);
		vi.stubGlobal('PRECOMPRESS', false);
		const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'static-reads-'));
		try {
			for (const name of ['plain.txt', 'some file.txt', 'about us.html']) {
				const file = path.join(dir, name);
				fs.writeFileSync(file, 'sample');
				fs.utimesSync(file, new Date(modified), new Date(modified));
			}
			const root = fs.realpathSync(dir);
			const stat = vi.spyOn(fs, 'statSync');
			try {
				cacheDir(dir, '', false);
				expect(stat.mock.calls.filter(([file]) => typeof file === 'string' && path.dirname(file) === root)).toEqual([]);
			} finally {
				stat.mockRestore();
			}
			// Client files and prerendered pages have separate roots.
			const client = path.join(dir, 'client');
			const immutable = path.join(client, '_app', 'immutable');
			fs.mkdirSync(immutable, { recursive: true });
			fs.writeFileSync(path.join(immutable, 'bundle.js'), 'sample');
			cacheDir(client, '', true);
		} finally {
			fs.rmSync(dir, { recursive: true, force: true });
		}

		// Even with dates enabled, an immutable file has no date validator.
		const asset = request('/_app/immutable/bundle.js', 'get', { 'if-unmodified-since': modified });
		expect(asset.status).toBe(200);
		expect(asset.headers['cache-control']).toContain('immutable');
		expect(asset.headers['last-modified']).toBeUndefined();
		expect(asset.reads).toEqual([]);

		for (const url of ['/plain.txt', '/some%20file.txt', '/about%20us']) {
			const cached = request(url, 'get', { 'if-modified-since': modified });
			expect(cached.status).toBe(dates ? 304 : 200);
			expect(cached.headers['last-modified']).toBe(dates ? modified : undefined);
			expect(cached.headers.etag).toBeTruthy();
			expect(cached.reads.sort()).toEqual(dates ? ['if-modified-since', 'if-unmodified-since'] : []);
			if (!dates) expect(cached.body.toString()).toBe('sample');
			const prior = { 'if-unmodified-since': 'Wed, 01 Jan 2020 03:04:05 GMT' };
			expect(request(url, 'head', prior).status).toBe(dates ? 412 : 200);
			expect(request(url, 'head', { 'if-none-match': cached.headers.etag }).status).toBe(304);
		}
	});
});
