import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { parseExpressionAt } from 'acorn';
import { expect, it } from 'vitest';

it('keeps prereleases off latest and stable releases off next', () => {
	const { version, publishConfig } = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
	const tag = publishConfig?.tag ?? 'latest';
	if (version.split('+', 1)[0].includes('-')) {
		expect(tag).toMatch(/^\S+$/);
		expect(tag).not.toBe('latest');
	} else {
		expect(tag).not.toBe('next');
	}
});

it('matches each dependency name literally when externalizing the server bundle', () => {
	// Evaluate the mapper the build hands to rollup, as written in the source.
	const src = readFileSync(new URL('../src/index.js', import.meta.url), 'utf8');
	const call = 'Object.keys(pkg.dependencies || {}).map(';
	const at = src.indexOf(call);
	expect(at).toBeGreaterThan(-1);
	const node = parseExpressionAt(src, at + call.length, { ecmaVersion: 'latest', sourceType: 'module' });
	const toPattern = new Function('return (' + src.slice(node.start, node.end) + ')')();
	const external = (name, id) => toPattern(name).test(id);
	expect(external('lodash.merge', 'lodash.merge')).toBe(true);
	expect(external('lodash.merge', 'lodash.merge/fp')).toBe(true);
	expect(external('lodash.merge', 'lodashXmerge')).toBe(false);
	expect(external('a+b', 'aab')).toBe(false);
	expect(external('a(b', 'a(b/sub')).toBe(true);
	expect(external('@scope/pkg', '@scope/pkg/sub')).toBe(true);
	expect(external('@scope/pkg', '@scope/pkg2')).toBe(false);
	// An empty key would otherwise externalize every absolute import.
	expect(external('', '/srv/app/server.js')).toBe(false);
	expect(external('', '')).toBe(false);
});

it('ends a refused upgrade cleanly when Node cannot restore the HTTP parser', () => {
	// Isolate the missing internal module from the test runner and other HTTP servers.
	const reply = execFileSync(process.execPath, ['--input-type=module', '-e', String.raw`
		import assert from 'node:assert/strict';
		import { once } from 'node:events';
		import { createServer } from 'node:http';
		import Module from 'node:module';
		import { connect } from 'node:net';

		const load = Module._load;
		Module._load = function (name) {
			if (name === '_http_server') throw new Error('HTTP parser unavailable');
			return load.apply(this, arguments);
		};
		const { prepareUpgradeRefusal, finishUpgradeRefusal } = await import('./src/runtime/handler/upgrade-refusal.js');
		Module._load = load;

		const server = createServer();
		server.once('upgrade', (req, socket, head) => {
			prepareUpgradeRefusal(socket, head, () => socket.destroy());
			finishUpgradeRefusal(socket, 'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n', false);
			// A write followed by a failed parser reinstall can deliver the same bytes.
			assert.equal(socket.writableEnded, true);
		});
		server.listen(0, '127.0.0.1');
		await once(server, 'listening');
		const client = connect(server.address().port, '127.0.0.1');
		client.write('GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n');
		client.pipe(process.stdout);
		await once(client, 'end');
		server.close();
	`], { cwd: new URL('../', import.meta.url), encoding: 'utf8', timeout: 10000 });
	expect(reply).toBe('HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n');
});
