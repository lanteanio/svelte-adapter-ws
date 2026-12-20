import { afterEach, describe, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

/** @type {Array<() => void>} */
const cleanups = [];
afterEach(() => {
	for (const fn of cleanups.splice(0)) fn();
});

/**
 * Build a payload under a unique env prefix, set the given env vars under
 * that prefix, and return the import promise plus teardown.
 *
 * @param {string} prefix
 * @param {Record<string, string>} env
 */
function bootWith(prefix, env) {
	for (const [k, v] of Object.entries(env)) process.env[prefix + k] = v;
	const payload = buildRuntime({ native: true, replace: { ENV_PREFIX: JSON.stringify(prefix) } });
	cleanups.push(() => {
		for (const k of Object.keys(env)) delete process.env[prefix + k];
		payload.cleanup();
	});
	return payload.importRuntime();
}

describe('boot-time refusals', () => {
	it.each(['SSL_CERT', 'SSL_KEY'])('identifies a partial TLS config with only %s', async (key) => {
		const boot = bootWith('SAW_B2_', { [key]: '/private/path.pem' });
		await expect(boot).rejects.toThrow('[ADAPTER-ERR-TLS-INCOMPLETE]');
		await expect(boot).rejects.toThrow('Incomplete TLS config: both SAW_B2_SSL_CERT and SAW_B2_SSL_KEY must be set.');
		await expect(boot).rejects.toThrow('SAW_B2_SSL_CERT: ' + (key === 'SSL_CERT' ? 'set' : 'missing'));
		await expect(boot).rejects.toThrow('SAW_B2_SSL_KEY: ' + (key === 'SSL_KEY' ? 'set' : 'missing'));
		await expect(boot).rejects.not.toThrow('/private/path.pem');
	});

	it('identifies a missing host pin and names the configured variables', async () => {
		const payload = buildRuntime({
			native: true,
			replace: { ENV_PREFIX: JSON.stringify('SAW_PIN_'), WS_ENABLED: 'true', WS_OPTIONS: '{}' }
		});
		cleanups.push(() => payload.cleanup());
		const boot = payload.importRuntime();
		await expect(boot).rejects.toThrow('[ADAPTER-ERR-ORIGIN-HOST-PIN]');
		await expect(boot).rejects.toThrow('no host pin is in place: SAW_PIN_ORIGIN env unset, SAW_PIN_HOST_HEADER env unset');
		await expect(boot).rejects.toThrow('SAW_PIN_SSL_CERT + SAW_PIN_SSL_KEY for native TLS');
	});

	it('refuses an invalid XFF_DEPTH', async () => {
		await expect(bootWith('SAW_B3_', { XFF_DEPTH: '0' })).rejects.toThrow(/Invalid XFF_DEPTH/);
		await expect(bootWith('SAW_B4_', { XFF_DEPTH: 'abc' })).rejects.toThrow(/Invalid XFF_DEPTH/);
	});

	it('refuses a malformed BODY_SIZE_LIMIT', async () => {
		await expect(bootWith('SAW_B5_', { BODY_SIZE_LIMIT: 'junk' })).rejects.toThrow(/Invalid BODY_SIZE_LIMIT/);
		await expect(bootWith('SAW_B6_', { BODY_SIZE_LIMIT: '-100' })).rejects.toThrow(/Invalid BODY_SIZE_LIMIT/);
	});

	it('refuses a malformed TRUSTED_PROXIES entry', async () => {
		await expect(bootWith('SAW_B7_', { TRUSTED_PROXIES: 'not-an-ip' })).rejects.toThrow(/not a valid IP/);
	});

	it('refuses a prefixed env var outside the family surface', async () => {
		await expect(bootWith('SAW_B8_', { NOT_A_KNOWN_VAR: '1' })).rejects.toThrow(/change envPrefix/);
	});

	it('accepts every var in the family env surface under a prefix', async () => {
		// Values chosen inert: no TLS pair, no cluster trigger, no proxy refusal.
		const payload = buildRuntime({ native: true, replace: { ENV_PREFIX: JSON.stringify('SAW_B9_') } });
		process.env.SAW_B9_ORIGIN = 'https://example.com';
		process.env.SAW_B9_XFF_DEPTH = '2';
		process.env.SAW_B9_ADDRESS_HEADER = 'x-forwarded-for';
		process.env.SAW_B9_BODY_SIZE_LIMIT = '1M';
		process.env.SAW_B9_WS_DEBUG = '0';
		cleanups.push(() => {
			for (const k of ['ORIGIN', 'XFF_DEPTH', 'ADDRESS_HEADER', 'BODY_SIZE_LIMIT', 'WS_DEBUG']) {
				delete process.env['SAW_B9_' + k];
			}
			payload.cleanup();
		});
		await expect(payload.importRuntime()).resolves.toBeTruthy();
	});
});
