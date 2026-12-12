import { randomUuid } from './runtime/runtime.js';
import { normalizeBodyLimits } from './runtime/utils/body-limits.js';
import { existsSync, readFileSync, writeFileSync, mkdirSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { rollup } from 'rollup';
import { nodeResolve } from '@rollup/plugin-node-resolve';
import commonjs from '@rollup/plugin-commonjs';
import json from '@rollup/plugin-json';
import { normalizeStaticCacheControl, normalizeStaticHeaders, renderStaticEnv, serializeRuntimeLiteral } from './build-config.js';
import { writeAndCloseRollupBundle, extraEntryImports, discoverExtraEntries } from './build-rollup-lifecycle.js';
import { listExcludedDotPaths } from './static-scan.js';
import {
	assertWireSubscribeAuthorization,
	assertProtectiveNumber,
	assertSharedOptionValues,
	assertEgressSection,
	describeUnknownOptionKeys,
	KNOWN_PRESSURE_OPTION_KEYS,
	KNOWN_EGRESS_OPTION_KEYS,
	KNOWN_EGRESS_CEILING_KEYS,
	DEFAULT_MAX_PAYLOAD_LENGTH
} from './config-guards.js';
import { normalizeMessageAdmission } from './runtime/utils/message-admission.js';
import { compileAccessibleWaitingRoomTemplate } from './runtime/utils/waiting-room-template.js';
import { assertMountPath, assertDistinctMounts } from './runtime/utils/mount-path.js';
import { DEFAULT_CLOSE_DRAIN_TIMEOUT_MS } from './runtime/handler/ws-close.js';

const runtimeDir = fileURLToPath(new URL('./runtime', import.meta.url).href);

/**
 * Import a build-time tool from the APP's dependency tree. A bare import
 * would resolve from this package's own location, which fails the moment the
 * adapter is npm-linked or file:-installed (the app's vite/esbuild are not
 * visible from there); resolving via the app's package.json covers both the
 * linked and the normally-installed shapes.
 *
 * @param {string} name
 */
async function importFromApp(name) {
	try {
		const { createRequire } = await import('node:module');
		const { pathToFileURL } = await import('node:url');
		const appRequire = createRequire(path.resolve('package.json'));
		return await import(pathToFileURL(appRequire.resolve(name)).href);
	} catch {
		return import(name);
	}
}

// Empty default WebSocket handler - subscribe/unsubscribe is handled by the
// runtime for ALL messages regardless of user handler.
const DEFAULT_WS_HANDLER = '// Built-in: subscribe/unsubscribe handled by the runtime\n';

/**
 * Every `websocket.*` option key the family declares. Keys whose lanes have
 * not shipped in this adapter REFUSE the build (see UNSHIPPED_WEBSOCKET_KEYS)
 * rather than silently no-op'ing; unknown keys warn like the top level.
 */
export const KNOWN_WEBSOCKET_OPTION_KEYS = new Set([
	'handler', 'path', 'authPath', 'adminPath', 'adminAuthAcknowledged', 'metrics', 'primaryInit', 'workers',
	'maxPayloadLength', 'idleTimeout', 'maxBackpressure', 'closeOnBackpressureLimit', 'closeDrainTimeoutMs', 'maxTopicSeqEntries',
	'sendPingsAutomatically', 'compression', 'allowedOrigins',
	'upgradeTimeout', 'upgradeRateLimit', 'upgradeRateLimitWindow', 'upgradeAdmission',
	'messageAdmission', 'egress',
	'authPathRateLimit', 'authPathRateLimitWindow',
	'pressure', 'protection', 'stateHashIntervalMs', 'consistencyAuditIntervalMs',
	'resourceGrowthAuditIntervalMs', 'postureExport',
	'allowSystemTopicSubscribe', 'authorizeWireSubscribe', 'allowNonAsciiTopics',
	'authPathRequireOrigin', 'compressCredentialedResponses', 'unsafeSameOriginWithoutHostPin'
]);

/**
 * Family websocket options whose lanes have not shipped here. A config that
 * sets one expects behavior this build cannot deliver, so the build refuses
 * loudly - a protection knob that silently does nothing is worse than an
 * error at the only moment anyone is watching.
 */
const UNSHIPPED_WEBSOCKET_KEYS = [];

/**
 * Object-valued options whose CONTENTS are also checked, keyed by dotted path.
 *
 * A top-level-only walk cannot see a typo one level down, and for
 * `upgradeAdmission` that is not cosmetic: `maxConcurent: 500` leaves the
 * handshake ceiling and cursor lane switched off (and the waiting room too
 * unless the separate `maxConnections` ceiling is enabled), silently. The
 * whole-lifetime socket bound is a separate option by design.
 *
 * `pressure` is milder - its thresholds are merged over defaults, so a typo
 * leaves the default threshold rather than "off" - but a dropped key there
 * still means the operator's tuning silently did nothing.
 */
export const KNOWN_NESTED_WEBSOCKET_OPTION_KEYS = {
	upgradeAdmission: new Set(['maxConcurrent', 'maxConnections', 'perTickBudget', 'maxDeferred', 'cursorLane', 'waitingRoom']),
	'upgradeAdmission.cursorLane': new Set(['fraction']),
	'upgradeAdmission.waitingRoom': new Set([
		'path', 'admitCheckPath', 'pollIntervalMs', 'retryAfterSeconds', 'template',
		'renderer', 'appName', 'statusUrl', 'supportUrl', 'incidentId'
	]),
	messageAdmission: new Set([
		'perConnectionRate', 'globalRate',
		'perConnectionBytesRate', 'globalBytesRate', 'rateWindowMs',
		'perConnectionConcurrent', 'globalConcurrent', 'maxQueue'
	]),
	// One set with the value judgment in config-guards.js, so the unknown-key
	// warning and the threshold guard can never recognize different keys.
	pressure: KNOWN_PRESSURE_OPTION_KEYS,
	// Same sharing rule for the egress ledger: the guard and the walk read one
	// key set. A typo'd ceiling (`deliverys`) would otherwise leave that
	// ceiling silently open while the operator believes it is enforced.
	egress: KNOWN_EGRESS_OPTION_KEYS,
	'egress.topic': KNOWN_EGRESS_CEILING_KEYS,
	'egress.tenant': KNOWN_EGRESS_CEILING_KEYS,
	// `workers: { comptue: 2 }` silently runs zero compute workers - the same
	// failure class, one level down, on a different option.
	workers: new Set(['compute']),
	postureExport: new Set(['path'])
};

/**
 * Every `websocket.*` key - at any depth this walk knows about - the adapter
 * does not recognize, as dotted paths. The adapt step warns on every returned
 * key.
 *
 * @param {Record<string, unknown> | null} websocket - normalized websocket options
 * @returns {string[]}
 */
export function unknownWebsocketOptionKeys(websocket) {
	if (!websocket || typeof websocket !== 'object') return [];
	/** @type {string[]} */
	const out = [];
	collectUnknownKeys(websocket, KNOWN_WEBSOCKET_OPTION_KEYS, '', out);
	return out;
}

/**
 * @param {Record<string, unknown>} bag
 * @param {Set<string>} known
 * @param {string} prefix
 * @param {string[]} out
 */
function collectUnknownKeys(bag, known, prefix, out) {
	for (const key of Object.keys(bag)) {
		const dotted = prefix ? `${prefix}.${key}` : key;
		if (!known.has(key)) {
			out.push(dotted);
			continue;
		}
		const nested = KNOWN_NESTED_WEBSOCKET_OPTION_KEYS[dotted];
		const value = bag[key];
		// `false` disables a whole section (waitingRoom, pressure) and an array
		// is never a section - neither has keys worth walking.
		if (nested && value && typeof value === 'object' && !Array.isArray(value)) {
			collectUnknownKeys(/** @type {Record<string, unknown>} */ (value), nested, dotted, out);
		}
	}
}

/**
 * The `wsOpts` payload serialized into the build as `WS_OPTIONS`. Every
 * runtime-tunable `websocket.*` key this adapter honors is threaded through
 * here - a documented key missing from this object would be silently dropped
 * at build time.
 *
 * @param {Record<string, any> | null} websocket - normalized websocket options
 * @param {string | false} adminPath - validated admin route prefix (or false)
 * @returns {Record<string, unknown>}
 */
export function serializeWsOptions(websocket, adminPath) {
	// A flag that RESTRICTS access must never be coerced: `=== true` reads
	// treat every other value as "off", so a misshaped value is a build error.
	assertWireSubscribeAuthorization(websocket, 'authorizeWireSubscribe');
	assertProtectiveNumber(websocket, 'upgradeRateLimit');
	assertProtectiveNumber(websocket, 'authPathRateLimit');
	const ZERO_WINDOW =
		'A zero WINDOW does not disable the limiter, it breaks it: every request then looks ' +
		'like a fresh window, the estimate evaluates to NaN, and NaN >= limit is false - so ' +
		'everything is admitted. Set the limit itself to 0 to disable it deliberately.';
	assertProtectiveNumber(websocket, 'upgradeRateLimitWindow', 'websocket.upgradeRateLimitWindow', { allowZero: false, zeroMeans: ZERO_WINDOW });
	assertProtectiveNumber(websocket, 'authPathRateLimitWindow', 'websocket.authPathRateLimitWindow', { allowZero: false, zeroMeans: ZERO_WINDOW });
	assertProtectiveNumber(websocket, 'maxPayloadLength', 'websocket.maxPayloadLength', {
		allowZero: false,
		ceiling: 0x7fffffff,
		zeroMeans:
			'ws reads maxPayload 0 as UNLIMITED, the opposite of a zero-byte ceiling. ' +
			'Raise the limit instead.'
	});
	assertProtectiveNumber(websocket, 'idleTimeout');
	assertProtectiveNumber(websocket, 'upgradeTimeout');
	assertProtectiveNumber(websocket, 'maxTopicSeqEntries');
	assertSharedOptionValues(websocket, (key) => `websocket.${key}`);
	normalizeMessageAdmission(websocket?.messageAdmission, 'websocket.messageAdmission');
	return {
		maxPayloadLength: websocket?.maxPayloadLength ?? DEFAULT_MAX_PAYLOAD_LENGTH,
		idleTimeout: websocket?.idleTimeout ?? 120,
		maxBackpressure: websocket?.maxBackpressure ?? 1024 * 1024,
		closeOnBackpressureLimit: websocket?.closeOnBackpressureLimit ?? false,
		closeDrainTimeoutMs: websocket?.closeDrainTimeoutMs ?? DEFAULT_CLOSE_DRAIN_TIMEOUT_MS,
		sendPingsAutomatically: websocket?.sendPingsAutomatically ?? true,
		compression: websocket?.compression ?? false,
		allowedOrigins: websocket?.allowedOrigins ?? 'same-origin',
		upgradeTimeout: websocket?.upgradeTimeout ?? 10,
		upgradeRateLimit: websocket?.upgradeRateLimit ?? 10,
		upgradeRateLimitWindow: websocket?.upgradeRateLimitWindow ?? 10,
		authPathRateLimit: websocket?.authPathRateLimit ?? 30,
		authPathRateLimitWindow: websocket?.authPathRateLimitWindow ?? 10,
		upgradeAdmission: websocket?.upgradeAdmission,
		messageAdmission: websocket?.messageAdmission,
		// The per-topic seq registry cap. Absent leaves the runtime on its
		// warn-threshold default, so a zero-config build keeps today's
		// behavior and only a deployment already in warned pathology moves.
		maxTopicSeqEntries: websocket?.maxTopicSeqEntries,
		pressure: websocket?.pressure,
		// The graduated protection posture over the 1 Hz pressure signal.
		// Absent leaves the runtime at 'normal', where the posture machine is
		// never constructed and every read is one null test.
		protection: websocket?.protection,
		// Local stream socket the live posture is pushed to. Absent means no
		// listener is opened.
		postureExport: websocket?.postureExport,
		// The per-worker consistency auditor's cadence. The one audit in this
		// section that defaults ON, so a build that omits the key still gets
		// the invariant net; 0 disables it and schedules no timer.
		consistencyAuditIntervalMs: websocket?.consistencyAuditIntervalMs ?? 5000,
		// The optional resource-growth trend auditor. Off by default: a trend
		// signal is probabilistic, so it is opt-in rather than always paid for.
		resourceGrowthAuditIntervalMs: websocket?.resourceGrowthAuditIntervalMs ?? 0,
		// The cross-worker state-hash reporter cadence. Off by default: with no
		// interval no timer is scheduled and the lane costs nothing, and in a
		// single process it never runs whatever this says.
		stateHashIntervalMs: websocket?.stateHashIntervalMs ?? 0,
		// Publish-egress window and ceilings (plain numbers, so the section
		// rides the JSON payload cleanly). The tenant resolver travels
		// separately as the handler module's egressTenantOf export - the one
		// carrier that reaches the runtime as a function.
		egress: websocket?.egress,
		allowSystemTopicSubscribe: websocket?.allowSystemTopicSubscribe === true,
		authorizeWireSubscribe: websocket?.authorizeWireSubscribe === 'strict'
			? 'strict'
			: websocket?.authorizeWireSubscribe === true,
		allowNonAsciiTopics: websocket?.allowNonAsciiTopics === true,
		authPathRequireOrigin: websocket?.authPathRequireOrigin !== false,
		compressCredentialedResponses: websocket?.compressCredentialedResponses === true,
		unsafeSameOriginWithoutHostPin: websocket?.unsafeSameOriginWithoutHostPin === true,
		// Silences the boot warning that the admin route carries no
		// adapter-level authentication. Set it once the app's admin() handler
		// gates its own requests - the adapter cannot detect that itself.
		adminAuthAcknowledged: websocket?.adminAuthAcknowledged === true,
		// Admin route prefix (validated above): a normalized path string
		// (default `/__realtime`) or `false` to disable the auto-mount.
		adminPath
	};
}

/**
 * Every top-level option key the adapter factory consumes. A key outside this
 * set warns and is ignored rather than refused, because an app pinning an
 * older adapter must still build with a config that carries a newer version's
 * key - only a KNOWN key with an unusable VALUE fails the build.
 */
export const KNOWN_ADAPTER_OPTION_KEYS = new Set([
	'out', 'precompress', 'envPrefix', 'healthCheckPath', 'readinessCheckPath',
	'tracing', 'staticHeaders', 'staticCacheControl', 'staticDotfiles', 'websocket',
	'warmup', 'bodyLimits'
]);

/**
 * Top-level keys the adapter does not recognize, each annotated with the
 * closest documented key when one is close enough to name. A `websocket.*`
 * option typed at the top level - the most likely way to lose a real option
 * here - is pointed to its nested home.
 *
 * @param {Record<string, unknown> | null | undefined} opts - raw adapter options
 * @returns {string[]}
 */
export function unknownAdapterOptionKeys(opts) {
	return describeUnknownOptionKeys(opts, KNOWN_ADAPTER_OPTION_KEYS, (key) =>
		KNOWN_WEBSOCKET_OPTION_KEYS.has(key) ? `websocket.${key}` : null
	);
}

/**
 * What the Vite plugin recorded about the module it bundled as the WS handler,
 * written beside the emitted chunk. Null when there is no record - an app can
 * place a `ws-handler.js` of its own, and older plugin builds wrote none.
 *
 * @param {string} tmp - the adapter build directory, which is also the SSR output dir
 * @returns {{ source: string, absolute: string | null, from: string } | null}
 */
export function readHandlerOrigin(tmp) {
	return readEmittedOrigin(`${tmp}/ws-handler.origin.json`);
}

/**
 * What the Vite plugin recorded about the module it bundled as the metrics
 * registry, written beside the emitted chunk. Null when there is no record -
 * older plugin builds wrote none, and the esbuild fallback writes none either.
 *
 * @param {string} tmp - the adapter build directory, which is also the SSR output dir
 * @returns {{ source: string, absolute: string | null, from: string } | null}
 */
export function readMetricsOrigin(tmp) {
	return readEmittedOrigin(`${tmp}/metrics-registry.origin.json`);
}

/**
 * @param {string} file
 * @returns {{ source: string, absolute: string | null, from: string } | null}
 */
function readEmittedOrigin(file) {
	try {
		const parsed = JSON.parse(readFileSync(file, 'utf8'));
		if (typeof parsed?.source !== 'string' || !parsed.source) return null;
		return {
			source: parsed.source,
			// Absolute where the plugin recorded one. `source` is relative to the
			// VITE root while this side resolves against its own cwd, so the two
			// only agree when those coincide - comparing the relative form would
			// report the same file as a mismatch in a monorepo or under an
			// explicit Vite `root`.
			absolute: typeof parsed.absolute === 'string' && parsed.absolute ? parsed.absolute : null,
			from: typeof parsed.from === 'string' ? parsed.from : 'unknown'
		};
	} catch {
		return null;
	}
}

/**
 * Two paths naming the same file. Compared after resolution so `./src/x.js`
 * and `src/x.js` agree, and case-insensitively on the platforms whose file
 * systems are, so a drive-letter or casing difference is not reported as a
 * configuration conflict.
 *
 * @param {string} a
 * @param {string} b
 * @returns {boolean}
 */
function samePath(a, b) {
	const left = path.resolve(a);
	const right = path.resolve(b);
	if (left === right) return true;
	return process.platform === 'win32' && left.toLowerCase() === right.toLowerCase();
}

/**
 * Refuse a build whose `websocket.handler` names a different module than the
 * one the Vite plugin actually bundled.
 *
 * The plugin resolves the handler and emits `ws-handler.js` before the adapter
 * runs, and the adapter then takes that file as it stands. So when the two
 * disagree the adapter's option loses - silently, while the build log reports
 * a handler was built. That is not a cosmetic drop: the module that wins
 * decides WHICH authorization hooks exist, and an app-supplied `subscribe`
 * hook stands the server-grant model down, so an accidental substitution can
 * disarm a gate the operator explicitly enabled.
 *
 * The plugin honors `websocket.handler` itself, so agreement is the normal
 * case; this catches the paths where it could not - an unreadable Svelte
 * config, a hand-written `ws-handler.js`, or a plugin from a different install.
 *
 * @param {string | null | undefined} handler - the adapter's `websocket.handler`
 * @param {{ source: string, absolute?: string | null, from: string } | null} origin - what the plugin recorded
 * @param {{ warn: (msg: string) => void }} log - builder.log
 */
export function assertBundledHandlerMatches(handler, origin, log) {
	if (!handler) return;

	if (!origin) {
		log.warn(
			`websocket.handler is set to '${handler}', but the WebSocket handler was already built ` +
			'by the Vite plugin and carries no record of which module it used, so the adapter ' +
			'cannot confirm the two agree.\n' +
			'  If the plugin and the adapter come from the same svelte-adapter-ws install this ' +
			'should not happen - check for a stale or duplicated copy of the package.'
		);
		return;
	}

	if (samePath(handler, origin.absolute ?? origin.source)) return;

	throw new Error(
		`websocket.handler names a different module than the one that was built.\n` +
		`  SvelteKit config  websocket.handler: ${JSON.stringify(handler)}\n` +
		`  actually bundled: ${JSON.stringify(origin.source)} (${origin.from})\n` +
		(origin.from.startsWith('auto-discovered')
			? '  The plugin fell back to auto-discovery, which also happens when it cannot read ' +
			  'the active SvelteKit adapter config - check that it exports this adapter instance.\n'
			: '') +
		'The Vite plugin resolves the WebSocket handler before the adapter runs, so the ' +
		'bundled module is the one that decides which upgrade/subscribe hooks your app has. ' +
		'Refusing the build rather than shipping the wrong one.\n' +
		'  Name the handler in ONE place - websocket.handler on the adapter is honored ' +
		'by the dev plugin too.'
	);
}

/**
 * Refuse a build whose `websocket.metrics` names a different module than the
 * one the Vite plugin actually bundled as the metrics registry.
 *
 * Same shape as the handler check above, with a different consequence: the
 * winning module decides WHICH registry instance the adapter's counters land
 * on. A substituted registry does not disarm authorization, it mis-scrapes -
 * every adapter counter increments on an instance no scrape route reads, which
 * presents as counters silently frozen at zero rather than as an error.
 *
 * @param {string | null | undefined} metrics - the adapter's `websocket.metrics`
 * @param {{ source: string, absolute?: string | null, from: string } | null} origin - what the plugin recorded
 * @param {{ warn: (msg: string) => void }} log - builder.log
 */
export function assertBundledMetricsMatches(metrics, origin, log) {
	if (!metrics) return;

	if (!origin) {
		log.warn(
			`websocket.metrics is set to '${metrics}', but the metrics registry was already built ` +
			'by the Vite plugin and carries no record of which module it used, so the adapter ' +
			'cannot confirm the two agree.\n' +
			'  If the plugin and the adapter come from the same svelte-adapter-ws install this ' +
			'should not happen - check for a stale or duplicated copy of the package.'
		);
		return;
	}

	if (samePath(metrics, origin.absolute ?? origin.source)) return;

	throw new Error(
		`websocket.metrics names a different module than the one that was built.\n` +
		`  SvelteKit config  websocket.metrics: ${JSON.stringify(metrics)}\n` +
		`  actually bundled: ${JSON.stringify(origin.source)} (${origin.from})\n` +
		'The Vite plugin resolves the metrics registry before the adapter runs, so the ' +
		'bundled module is the instance every adapter counter lands on. Refusing the build ' +
		'rather than shipping counters that increment where no scrape route reads.'
	);
}

/**
 * The build-time warning naming every static path the dotfile rule refuses.
 *
 * The wording has to survive its own list. The `.well-known` carve-out exempts
 * the first path SEGMENT, not the tree beneath it, so `.well-known/.nested`
 * appears among the refused paths - and a message claiming `.well-known/ is
 * always served` would be contradicted by the very list it introduces.
 *
 * @param {string[]} refused - refused static paths, relative and already deduped
 * @returns {string}
 */
export function renderRefusedDotfileWarning(refused) {
	return (
		'[adapter-ws] not served - dotfiles are refused by default (a top-level ' +
		`.well-known/ still serves its own non-dot files): ${refused.join(', ')}. ` +
		'Rename the file to serve it, or set staticDotfiles: true to serve every dotfile.'
	);
}

/**
 * Bundle a user-authored server module (the ws-handler fallback) through
 * esbuild, resolving SvelteKit aliases ($lib, kit.alias) and the $env / $app
 * virtual modules the way the app's own build would.
 *
 * @param {import('@sveltejs/kit').Builder} builder
 * @param {string} entry - path to the user module to bundle
 * @param {string} outfile - destination in the build temp dir
 * @param {boolean} [viteFallback] - the Vite plugin can bundle this entry
 */
async function esbuildServerModule(builder, entry, outfile, viteFallback = false) {
	const kitConfig = builder.config.paths ? builder.config : builder.config.kit;
	let esbuild;
	try {
		esbuild = await importFromApp('esbuild');
	} catch (error) {
		if (!viteFallback || error.code !== 'ERR_MODULE_NOT_FOUND') throw error;
		throw new Error(
			"WebSocket handlers and metrics require the Vite plugin when esbuild is not installed. " +
			"Add uws() from 'svelte-adapter-ws/vite' after the sveltekit plugin in your Vite config.",
			{ cause: error }
		);
	}
	const { loadEnv } = await importFromApp('vite');
	const libDir = path.resolve(kitConfig.files?.lib || 'src/lib');
	const publicPrefix = kitConfig.env?.publicPrefix ?? 'PUBLIC_';
	const allEnv = loadEnv('production', process.cwd(), '');
	const version = kitConfig.version?.name ?? '';
	/** @type {Record<string, string>} */
	const aliasMap = { '$lib': libDir };
	const kitAliases = kitConfig.alias;
	if (kitAliases) {
		for (const [key, value] of Object.entries(kitAliases)) {
			if (!(key in aliasMap)) aliasMap[key] = path.resolve(value);
		}
	}
	await esbuild.build({
		entryPoints: [path.resolve(entry)],
		bundle: true,
		format: 'esm',
		platform: 'node',
		outfile,
		alias: aliasMap,
		packages: 'external',
		plugins: [{
			name: 'sveltekit-virtual-modules',
			setup(build) {
				build.onResolve({ filter: /^\$(env|app)\// }, (args) => ({
					path: args.path,
					namespace: 'sveltekit'
				}));
				build.onLoad({ filter: /.*/, namespace: 'sveltekit' }, (args) => {
					if (args.path === '$app/environment') {
						return { contents: `export const dev = false;\nexport const building = false;\nexport const version = ${JSON.stringify(version)};` };
					}
					const isPublic = args.path.includes('/public');
					const isStatic = args.path.includes('/static');
					if (!isStatic) {
						if (isPublic) {
							return { contents: `export const env = new Proxy(process.env, { get(t, k) { return typeof k === 'string' && k.startsWith(${JSON.stringify(publicPrefix)}) ? t[k] : undefined; }, ownKeys(t) { return Object.keys(t).filter(k => k.startsWith(${JSON.stringify(publicPrefix)})); }, has(t, k) { return typeof k === 'string' && k.startsWith(${JSON.stringify(publicPrefix)}) && k in t; }, getOwnPropertyDescriptor(t, k) { if (typeof k === 'string' && k.startsWith(${JSON.stringify(publicPrefix)}) && k in t) return { value: t[k], enumerable: true, configurable: true }; return undefined; } });` };
						}
						return { contents: 'export const env = process.env;' };
					}
					return { contents: renderStaticEnv(allEnv, publicPrefix, isPublic, message => builder.log.warn(message)) };
				});
			}
		}]
	});
}

/** @type {import('./index.js').default} */
export default function (opts = {}) {
	const { out = 'build', precompress = true, envPrefix = '', healthCheckPath = '/healthz', readinessCheckPath = '/readyz' } = opts;
	if (typeof envPrefix !== 'string') throw new TypeError('envPrefix must be a string.');

	// Readiness-gated boot warmup: render the configured paths once during the
	// `starting` window so the SSR render path is warm before the readiness
	// probe reports ready (a cold first render costs ~20x a warm one, and a
	// load balancer routes the first real client the moment readiness turns
	// green). Default on, warming '/'; `false` disables it; `{ paths }` names
	// the routes to warm. The value is baked to the list of paths (or an empty
	// list when disabled).
	const bodyLimits = normalizeBodyLimits(opts.bodyLimits);
	const warmupOption = opts.warmup === undefined ? true : opts.warmup;
	let warmupPaths;
	if (warmupOption === false) {
		warmupPaths = [];
	} else if (warmupOption === true) {
		warmupPaths = ['/'];
	} else if (warmupOption && typeof warmupOption === 'object' && Array.isArray(warmupOption.paths)) {
		if (!warmupOption.paths.every((p) => typeof p === 'string' && p[0] === '/')) {
			throw new Error(
				`warmup.paths must be an array of absolute pathname strings starting with '/' ` +
				`(e.g. ['/', '/dashboard']), got ${JSON.stringify(warmupOption.paths)}.`
			);
		}
		warmupPaths = warmupOption.paths.slice();
	} else {
		throw new Error(
			`warmup must be true, false, or an object like { paths: ['/'] }, got ${JSON.stringify(warmupOption)}.`
		);
	}

	const tracingOption = opts.tracing;
	if (tracingOption != null && (typeof tracingOption !== 'string' || tracingOption.trim() === '')) {
		throw new Error(
			"tracing must be a non-empty module path string (e.g. './src/lib/server/tracing.js') " +
			'whose default or named tracing export implements startSpan(name, options).'
		);
	}
	const tracingPath = typeof tracingOption === 'string' ? tracingOption.trim() : null;

	// `false` disables the liveness route, and so do `null` and `''`, which the
	// runtime has always read as no route at all.
	const healthCheckMounted = healthCheckPath !== false && healthCheckPath !== null && healthCheckPath !== '';
	if (healthCheckMounted) assertMountPath('healthCheckPath', healthCheckPath);
	// Readiness probe path (distinct from the `healthCheckPath` liveness probe):
	// reports 503 once graceful shutdown begins so a load balancer drains the
	// instance. Default `/readyz`; set `false` to disable. Validated here so a
	// misconfiguration fails the build rather than silently no-op'ing.
	if (readinessCheckPath !== false) {
		if (typeof readinessCheckPath !== 'string' || readinessCheckPath[0] !== '/') {
			throw new Error(
				`readinessCheckPath must be an absolute path string starting with '/' ` +
				`(e.g. '/readyz'), or false to disable the readiness route - ` +
				`got ${JSON.stringify(readinessCheckPath)}.`
			);
		}
		assertMountPath('readinessCheckPath', readinessCheckPath);
		if (healthCheckPath !== false && readinessCheckPath === healthCheckPath) {
			throw new Error(
				`readinessCheckPath ('${readinessCheckPath}') must differ from healthCheckPath ('${healthCheckPath}') - ` +
				`liveness and readiness are distinct probes (a readiness 503 during drain must not trip a liveness restart).`
			);
		}
	}

	// Normalize websocket config: true -> {}, false/undefined -> null
	const websocket =
		opts.websocket === true
			? {}
			: opts.websocket || null;

	// Validate `staticHeaders` eagerly so a misshaped value fails before any
	// build work. The reserved-key warning needs builder.log, so it is emitted
	// inside adapt(); the throw-on-bad-shape path runs here at factory time.
	const staticHeadersResult = normalizeStaticHeaders(opts.staticHeaders);
	const staticCacheControl = normalizeStaticCacheControl(opts.staticCacheControl);

	if (opts.staticDotfiles !== undefined && typeof opts.staticDotfiles !== 'boolean') {
		// JSON.stringify throws on a BigInt and erases functions and Symbols;
		// String() throws on a null-prototype object. The tag form renders any
		// object, String() everything else.
		const shown = typeof opts.staticDotfiles === 'object' && opts.staticDotfiles !== null
			? Object.prototype.toString.call(opts.staticDotfiles)
			: String(opts.staticDotfiles);
		throw new Error(
			`staticDotfiles must be a boolean - got ${shown} (${typeof opts.staticDotfiles}). ` +
			'The default (false) refuses every dot-segment static path, except that a ' +
			'top-level .well-known/ keeps serving its own non-dot files; true indexes ' +
			'and serves them all.'
		);
	}
	const staticDotfiles = opts.staticDotfiles === true;

	if (websocket) {
		for (const key of UNSHIPPED_WEBSOCKET_KEYS) {
			if (websocket[key] !== undefined) {
				throw new Error(
					`[adapter-ws] websocket.${key} is not supported by svelte-adapter-ws. ` +
					'This build cannot deliver the behavior the option asks for; remove the ' +
					'option, or use svelte-adapter-uws, where it is supported.'
				);
			}
		}
		// The holding page an operator supplies, judged here rather than at
		// boot: a renderer is a module PATH (a live function cannot survive the
		// options serialization), the two override forms are mutually
		// exclusive, and a template string is compiled now so a broken token or
		// an inaccessible document fails the build instead of the first
		// refusal a real user sees.
		const waitingRoomTemplate = websocket.upgradeAdmission?.waitingRoom?.template;
		const waitingRoomRenderer = websocket.upgradeAdmission?.waitingRoom?.renderer;
		if (waitingRoomRenderer != null && typeof waitingRoomRenderer !== 'string') {
			throw new Error(
				`websocket.upgradeAdmission.waitingRoom.renderer must be a module path string ` +
				`(e.g. './src/lib/server/waiting-room.js') - got ${JSON.stringify(waitingRoomRenderer)}.`
			);
		}
		if (typeof waitingRoomRenderer === 'string' && waitingRoomRenderer.trim() === '') {
			throw new Error(
				'websocket.upgradeAdmission.waitingRoom.renderer must not be an empty module path.'
			);
		}
		if (waitingRoomRenderer && waitingRoomTemplate != null) {
			throw new Error(
				'websocket.upgradeAdmission.waitingRoom.renderer and .template are mutually exclusive.'
			);
		}
		if (typeof waitingRoomTemplate === 'string') {
			compileAccessibleWaitingRoomTemplate(waitingRoomTemplate);
		}
		if (websocket.handler != null && typeof websocket.handler !== 'string') {
			throw new Error(
				`websocket.handler must be a path string (e.g. './src/lib/server/ws.js') - ` +
				`got ${JSON.stringify(websocket.handler)}.`
			);
		}
	}

	// Every path the adapter mounts, checked when the config is read so a
	// misspelled mount fails `vite dev` and the build alike, before any bundling.
	const wsPath = websocket?.path ?? '/ws';
	if (wsPath[0] !== '/') {
		throw new Error(
			`websocket.path must start with '/' - got '${wsPath}'. Use '/${wsPath}' instead.`
		);
	}
	const wsAuthPath = websocket?.authPath ?? '/__ws/auth';
	if (wsAuthPath[0] !== '/') {
		throw new Error(
			`websocket.authPath must start with '/' - got '${wsAuthPath}'. Use '/${wsAuthPath}' instead.`
		);
	}
	if (wsAuthPath === wsPath) {
		throw new Error(
			`websocket.authPath ('${wsAuthPath}') must differ from websocket.path ('${wsPath}').`
		);
	}
	// Admin / observability route prefix. The adapter auto-mounts the WS
	// handler's `admin(request)` export here (before the SSR catch-all)
	// when it is exported. Default `/__realtime`; set a string to relocate
	// it; set `false` to disable the auto-mount entirely (e.g. when mounting
	// it yourself via a SvelteKit `+server.js` route with your own
	// middleware). The realtime admin handler is mount-prefix agnostic, so a
	// custom path is configured in this one place.
	let adminPath = websocket?.adminPath;
	if (adminPath === undefined || adminPath === null) adminPath = '/__realtime';
	if (adminPath !== false) {
		if (typeof adminPath !== 'string' || adminPath[0] !== '/') {
			throw new Error(
				`websocket.adminPath must be an absolute path string starting with '/' ` +
				`(e.g. '/__realtime'), or false to disable the auto-mounted admin route - ` +
				`got ${JSON.stringify(adminPath)}.`
			);
		}
		adminPath = adminPath.replace(/\/+$/, '');
		if (adminPath === '') {
			throw new Error(
				`websocket.adminPath cannot be '/' or empty - use a non-root prefix like '/__realtime', or false to disable.`
			);
		}
		if (adminPath === wsPath || adminPath === wsAuthPath) {
			throw new Error(
				`websocket.adminPath ('${adminPath}') must differ from websocket.path ('${wsPath}') and websocket.authPath ('${wsAuthPath}').`
			);
		}
	}
	if (websocket?.metrics != null && typeof websocket.metrics !== 'string') {
		throw new Error(
			"websocket.metrics must be a module path string (e.g. './src/lib/server/metrics.js') " +
			'whose default export is your registry. Passing a live registry object no longer works: ' +
			'adapter options are serialized into the build, so a live object never reached the ' +
			'production runtime. Move `export const metrics = createMetrics()` into its own module, ' +
			'point `websocket.metrics` at that path, and read the populated registry at runtime via ' +
			'`platform.metrics` (e.g. in a /metrics +server.js route). See the README metrics section.'
		);
	}
	// The characters of every mounted path, then their overlaps. Without
	// WebSockets only the probes are mounted; the waiting-room pages only
	// while an admission ceiling engages the room, with the runtime's defaults.
	assertMountPath('websocket.path', wsPath);
	assertMountPath('websocket.authPath', wsAuthPath);
	if (adminPath !== false) assertMountPath('websocket.adminPath', adminPath, Error, { prefix: true });
	/** @type {Array<[string, string]>} */
	const exactMounts = websocket !== null ? [['websocket.path', wsPath], ['websocket.authPath', wsAuthPath]] : [];
	if (healthCheckMounted) exactMounts.push(['healthCheckPath', healthCheckPath]);
	if (readinessCheckPath !== false) exactMounts.push(['readinessCheckPath', readinessCheckPath]);
	const admissionOption = websocket?.upgradeAdmission;
	const waitingRoomOption = admissionOption?.waitingRoom;
	if (admissionOption && (admissionOption.maxConcurrent > 0 || admissionOption.maxConnections > 0 || admissionOption.perTickBudget > 0) &&
		waitingRoomOption !== false) {
		const room = waitingRoomOption && typeof waitingRoomOption === 'object' ? waitingRoomOption : {};
		const roomPath = room.path ?? '/__waiting-room';
		const admitCheckPath = room.admitCheckPath ?? '/__admit-check';
		assertMountPath('websocket.upgradeAdmission.waitingRoom.path', roomPath);
		assertMountPath('websocket.upgradeAdmission.waitingRoom.admitCheckPath', admitCheckPath);
		exactMounts.push(['websocket.upgradeAdmission.waitingRoom.path', roomPath], ['websocket.upgradeAdmission.waitingRoom.admitCheckPath', admitCheckPath]);
	}
	assertDistinctMounts(exactMounts, websocket !== null && adminPath !== false ? [['websocket.adminPath', adminPath]] : []);

	if (websocket) {
		// A misshaped ceiling must fail at the factory, before any build work:
		// a typo'd egress key would otherwise leave that ceiling silently open
		// while the operator believes it is enforced. The seq-registry cap
		// rides the same rule - a bad value would fall back to the default
		// bound and silently size nothing the operator asked for.
		assertEgressSection(websocket);
		assertProtectiveNumber(websocket, 'maxTopicSeqEntries');
		if (websocket.primaryInit != null && typeof websocket.primaryInit !== 'string') {
			throw new Error(
				"websocket.primaryInit must be a module path string (e.g. './src/lib/server/cluster.js') " +
				'whose default (or named `primaryInit`) export is a function run once in the primary thread ' +
				'before workers spawn. A live function cannot be passed: adapter options are serialized into ' +
				'the build, so it would never reach the production runtime.'
			);
		}
	}

	// Worker roles: `websocket.workers.compute` is how many of the cluster's
	// CLUSTER_WORKERS total are dedicated compute workers (no listen socket;
	// app-driven via the primaryInit shared memory). io = total - compute.
	// Serialized into the primary-visible WORKERS_CONFIG placeholder (plain
	// data - the count - so it rides the JSON cleanly, unlike primaryInit).
	let computeWorkers = 0;
	if (websocket?.workers != null) {
		const w = websocket.workers;
		if (typeof w !== 'object' || Array.isArray(w)) {
			throw new Error('websocket.workers must be an object, e.g. { compute: 2 }.');
		}
		if (w.compute != null) {
			if (!Number.isInteger(w.compute) || w.compute < 0) {
				throw new Error(
					`websocket.workers.compute must be a non-negative integer (how many of the ` +
					`CLUSTER_WORKERS total are compute workers), got ${JSON.stringify(w.compute)}.`
				);
			}
			computeWorkers = w.compute;
		}
	}

	return {
		name: 'adapter-ws',
		bodyLimits,

		// The dev plugin reads the same environment namespace as the build.
		envPrefix,

		// Read by the Vite plugin (src/vite.js) so this one value drives both
		// surfaces. The plugin resolves the WS handler and emits it BEFORE the
		// adapter runs, so without this the plugin could not see the adapter's
		// choice and would bundle whatever auto-discovery found instead.
		websocketHandler: websocket?.handler ?? null,
		websocketPath: websocket?.path ?? null,
		websocketAuthPath: websocket?.authPath ?? null,

		// Same contract for the metrics registry. The plugin emits the module as
		// a chunk of the app's own SSR build, which is what makes the registry
		// ONE instance: Rollup dedupes the module between this entry and every
		// route that imports it, so `platform.metrics` and an app-graph import
		// read the same object. The adapter's esbuild fallback cannot do that -
		// a separate bundle is a separate instance by construction.
		websocketMetrics: websocket?.metrics ?? null,

		async adapt(builder) {
			const kitConfig = builder.config.paths ? builder.config : builder.config.kit;
			const tmp = builder.getBuildDirectory('adapter-ws');

			builder.rimraf(out);
			builder.rimraf(tmp);
			builder.mkdirp(tmp);

			builder.log.minor('Copying assets');
			builder.writeClient(`${out}/client${kitConfig.paths.base}`);
			builder.writePrerendered(`${out}/prerendered${kitConfig.paths.base}`);

			if (precompress) {
				builder.log.minor('Compressing assets');
				await Promise.all([
					builder.compress(`${out}/client`),
					builder.compress(`${out}/prerendered`)
				]);
			}

			builder.log.minor('Building server');

			builder.writeServer(tmp);

			if (typeof builder.generateServerInstance === 'function') {
				builder.generateServerInstance(`${tmp}/manifest.js`, { serverDirectory: tmp });
			} else {
				writeFileSync(`${tmp}/manifest.js`, [
					"import { Server } from './index.js';",
					`const manifest = ${builder.generateManifest({ relativePath: './' })};`,
					'export const server = new Server(manifest);'
				].join('\n\n'));
			}
			writeFileSync(
				`${tmp}/manifest.js`,
				[
					readFileSync(`${tmp}/manifest.js`, 'utf8'),
					`export const appPath = ${JSON.stringify(builder.getAppPath())};`,
					`export const prerendered = new Set(${JSON.stringify(builder.prerendered.paths)});`,
					`export const base = ${JSON.stringify(kitConfig.paths.base)};`,
					`export const routePatterns = [${(builder.routes ?? []).map(route => `[${JSON.stringify(route.id)}, ${String(route.pattern)}]`).join(', ')}];`
				].join('\n\n')
			);

			// - WebSocket handler module -----------------------------------------
			if (websocket) {
				if (existsSync(`${tmp}/ws-handler.js`)) {
					// The plugin already resolved and emitted the handler. Confirm it
					// bundled the module this adapter was configured with, and name
					// that module in the log, so a substitution is visible in the
					// build output instead of hiding behind "a handler was built".
					const origin = readHandlerOrigin(tmp);
					assertBundledHandlerMatches(websocket.handler, origin, builder.log);
					builder.log.minor(
						origin
							? `WebSocket handler: ${origin.source} (${origin.from}, built by Vite plugin)`
							: 'WebSocket handler: built by Vite plugin'
					);
				} else {
					let handlerFile = websocket.handler;
					if (!handlerFile) {
						const candidates = ['src/hooks.ws.js', 'src/hooks.ws.ts', 'src/hooks.ws.mjs'];
						for (const candidate of candidates) {
							if (existsSync(candidate)) {
								handlerFile = candidate;
								break;
							}
						}
					}
					if (handlerFile) {
						if (!existsSync(handlerFile) && (handlerFile.startsWith('./') || handlerFile.startsWith('../'))) {
							throw new Error(
								`[adapter-ws] WebSocket handler ${JSON.stringify(handlerFile)} does not exist.`
							);
						}
						// Bundle through esbuild to resolve SvelteKit aliases and TS.
						await esbuildServerModule(builder, handlerFile, `${tmp}/ws-handler.js`, true);
						builder.log.minor(`WebSocket handler: ${handlerFile} (esbuild fallback)`);
						builder.log.warn(
							'To share modules between hooks.ws and the server bundle, put uws() immediately ' +
							'after the existing SvelteKit plugin in your Vite config. Add this import.\n' +
							"  import uws from 'svelte-adapter-ws/vite';"
						);
					} else {
						writeFileSync(`${tmp}/ws-handler.js`, DEFAULT_WS_HANDLER);
						builder.log.minor('WebSocket enabled (built-in handler)');
					}
				}
			} else {
				writeFileSync(`${tmp}/ws-handler.js`, '// No WebSocket handler configured\n');
			}

			// - Metrics registry module -------------------------------------------
			// `websocket.metrics` is a module PATH (like `handler`): adapter options
			// are serialized into the build, so a live registry object could never
			// reach the runtime - it must arrive as bundled code. The generated
			// module re-exports the user's registry as its default export; the
			// runtime imports it, populates it, and exposes it on `platform.metrics`
			// for a scrape route to read. A `null` stub is ALWAYS written, even with
			// the WebSocket lane off, so the placeholder import resolves.
			const metricsPath = websocket?.metrics;
			if (metricsPath && existsSync(`${tmp}/metrics-registry.js`)) {
				// The plugin emitted the registry as a chunk of the app's SSR build,
				// so the user's module lands in a shared chunk imported by BOTH this
				// entry and every route that imports it - one instance, and an app
				// scrape route that reads the module directly sees the adapter's
				// counters. Verify it bundled the module this config names.
				assertBundledMetricsMatches(metricsPath, readMetricsOrigin(tmp), builder.log);
				builder.log.minor('Metrics registry: built by Vite plugin (one instance, shared with the app graph)');
			} else if (metricsPath) {
				const metricsEntry = `${tmp}/metrics-entry-src.js`;
				// Pass the namespace through a function so esbuild does not statically
				// resolve `.default`/`.metrics`/`.registry` against the user's module
				// and warn for whichever export form they did not use.
				writeFileSync(
					metricsEntry,
					`import * as m from ${JSON.stringify(path.resolve(metricsPath))};\n` +
					'const pick = (ns) => ns.default ?? ns.metrics ?? ns.registry ?? null;\n' +
					'export default pick(m);\n'
				);
				await esbuildServerModule(builder, metricsEntry, `${tmp}/metrics-registry.js`, true);
				builder.log.minor(`Metrics registry: ${metricsPath}`);
				// A standalone bundle is its own instance of the module. Adapter
				// counters land on it; an app-graph import instantiates a second
				// copy, reads that one, and re-runs any module-level side effect.
				// Only reachable without the Vite plugin, which bundles the registry
				// into the app graph instead - so say exactly what restores the
				// single instance.
				builder.log.warn(
					'websocket.metrics was bundled standalone: the adapter writes its counters ' +
					`to this copy of '${metricsPath}', and any app module importing it ` +
					'instantiates and reads a second copy. Read the populated registry via ' +
					"platform.metrics, or add the adapter's Vite plugin (import ws from " +
					"'svelte-adapter-ws/vite') so the registry is bundled into the app graph " +
					'as one shared instance.'
				);
			} else {
				writeFileSync(`${tmp}/metrics-registry.js`, 'export default null;\n');
			}

			// - primaryInit module ------------------------------------------------
			// Like `handler`, this is a module PATH, not a live function: it is
			// bundled as its own isolated rollup entry whose default export (or a
			// named `primaryInit` export) runs ONCE in the cluster primary before
			// any worker spawns. Importing the entry must never pull the app graph
			// into the primary, which is why it gets its own bundle.
			const primaryInitPath = websocket?.primaryInit;
			if (primaryInitPath && existsSync(`${tmp}/primary-init.js`)) {
				builder.log.minor('primaryInit: built by Vite plugin');
			} else if (primaryInitPath) {
				const primaryInitEntry = `${tmp}/primary-init-src.js`;
				// Pass the namespace through a pick() so esbuild does not
				// statically resolve `.default`/`.primaryInit` against the user's
				// module and warn for whichever export form they did not use.
				writeFileSync(
					primaryInitEntry,
					`import * as m from ${JSON.stringify(path.resolve(primaryInitPath))};\n` +
					'const pick = (ns) => ns.default ?? ns.primaryInit ?? null;\n' +
					'export default pick(m);\n'
				);
				await esbuildServerModule(builder, primaryInitEntry, `${tmp}/primary-init.js`);
				builder.log.minor(`primaryInit: ${primaryInitPath}`);
			} else {
				writeFileSync(`${tmp}/primary-init.js`, 'export default null;\n');
			}

			// `workers: { comptue: 2 }` would silently run zero compute workers -
			// the same unknown-key failure class as the top level, one level down.
			if (websocket?.workers != null && typeof websocket.workers === 'object' && !Array.isArray(websocket.workers)) {
				const unknownWorkerKeys = describeUnknownOptionKeys(websocket.workers, new Set(['compute']));
				if (unknownWorkerKeys.length) {
					builder.log.warn(
						`[adapter-ws] unknown websocket.workers option(s): ${unknownWorkerKeys.join(', ')} - ` +
						'not recognized by the adapter and ignored. The one recognized key is compute.'
					);
				}
			}

			// The public @sveltejs/kit/node primitives the runtime is built on,
			// bundled INTO the build output. The copied runtime cannot import
			// '@sveltejs/kit/node' from node_modules at deploy time - kit is a
			// devDependency in most apps and absent from a production install -
			// so the primitives ride the server bundle like the app itself does.
			writeFileSync(
				`${tmp}/kit-node.js`,
				// SvelteKit 2.0 has no createReadableStream export. Use the same
				// Node primitives for asset reads across the supported Kit versions.
				"export { getRequest, setResponse } from '@sveltejs/kit/node';\n" +
				"import { createReadStream } from 'node:fs';\n" +
				"import { Readable } from 'node:stream';\n" +
				"export const createReadableStream = file => Readable.toWeb(createReadStream(file));\n"
			);

			const pkg = JSON.parse(readFileSync('package.json', 'utf8'));

			/** @type {Record<string, string>} */
			const input = {
				index: `${tmp}/index.js`,
				manifest: `${tmp}/manifest.js`,
				'kit-node': `${tmp}/kit-node.js`,
				'ws-handler': `${tmp}/ws-handler.js`,
				'metrics-registry': `${tmp}/metrics-registry.js`,
				'primary-init': `${tmp}/primary-init.js`
			};

			if (builder.hasServerInstrumentationFile?.()) {
				input['instrumentation.server'] = `${tmp}/instrumentation.server.js`;
			}

			// Include extra entry files written by Vite plugins (e.g. __live-registry.js).
			// Only picks up __-prefixed files to avoid bundling SvelteKit internals.
			const extraEntries = discoverExtraEntries(readdirSync(tmp), Object.values(input).map(f => path.basename(f)));
			for (const name of extraEntries) input[name] = `${tmp}/${name}.js`;

			// Bundle the Vite output so that deployments only need their
			// production dependencies. Anything in devDependencies gets
			// included in the bundled code.
			const bundle = await rollup({
				input,
				external: [
					// dependencies could have deep exports, so we need a regex
					...Object.keys(pkg.dependencies || {}).map((d) => new RegExp(`^${d}(\\/.*)?$`)),
					// the transport library stays external - it is this adapter's
					// own runtime dependency and ships with it
					/^ws$/
				],
				plugins: [
					nodeResolve({
						preferBuiltins: true,
						exportConditions: ['node']
					}),
					commonjs({ strictRequires: true }),
					json()
				],
				onwarn(warning, warn) {
					// Rollup's default for an unresolved import is a warning and
					// a bare specifier left in the bundle - which surfaces only
					// at deploy time, on a machine with no devDependencies to
					// fall back on. Refusing the build here is the loud version.
					if (warning.code === 'UNRESOLVED_IMPORT') {
						throw new Error(
							`[adapter-ws] could not resolve ${JSON.stringify(warning.exporter)} ` +
							`imported by ${JSON.stringify(warning.id)} - the server bundle must be ` +
							'self-contained apart from its declared runtime dependencies.'
						);
					}
					warn(warning);
				}
			});

			const written = await writeAndCloseRollupBundle(bundle, {
				dir: `${out}/server`,
				format: 'esm',
				sourcemap: true,
				chunkFileNames: 'chunks/[name]-[hash].js'
			});

			// Loud on unknown top-level keys: a key the factory does not read is
			// dropped silently otherwise. Warned, never refused: an app pinning
			// an older adapter must still build with a config carrying a newer
			// version's key.
			const unknownTopLevelKeys = unknownAdapterOptionKeys(opts);
			if (unknownTopLevelKeys.length) {
				builder.log.warn(
					`[adapter-ws] unknown adapter option(s): ${unknownTopLevelKeys.join(', ')} - ` +
					'not recognized by the adapter and ignored. Check the spelling against the ' +
					'documented adapter options.'
				);
			}

			// staticHeaders: app-chosen response headers for static and prerendered
			// assets (CSP, HSTS, X-Frame-Options, ...). These bypass the SvelteKit
			// `handle` hook, which only runs on the SSR path - so security headers
			// set there never reach static/prerendered responses. Reserved
			// transfer/caching headers are stripped (the handler owns them); warn
			// so a dropped override is never silent.
			if (staticHeadersResult.dropped.length) {
				builder.log.warn(
					`[adapter-ws] staticHeaders ignored: ${staticHeadersResult.dropped.join(', ')}. ` +
					'These transfer/caching/range headers are managed by the static file ' +
					'handler and cannot be overridden (content-type, content-encoding, etag, ' +
					'cache-control, vary, accept-ranges, ...). Use staticCacheControl for ' +
					'path-specific cache policies. Every other header is applied.'
				);
			}

			// Dotfiles are excluded from the static index by default, so a
			// dot-path in the output would 404 in production with nothing saying
			// why. Say so here, where the file is still in front of the developer.
			if (!staticDotfiles) {
				const outBase = kitConfig.paths.base;
				const refused = [...new Set([
					...listExcludedDotPaths(`${out}/client${outBase}`, precompress),
					...listExcludedDotPaths(`${out}/prerendered${outBase}`, precompress)
				])];
				if (refused.length) {
					builder.log.warn(renderRefusedDotfileWarning(refused));
				}
			}

			// WebSocket path config, serialized as globals for the runtime.
			const wsOpts = serializeWsOptions(websocket, adminPath);

			// Loud on unknown websocket.* keys: options are serialized into the
			// build, so a key the adapter does not recognize would be dropped
			// silently - warn so a typo surfaces instead of no-op'ing.
			const unknownWsKeys = unknownWebsocketOptionKeys(websocket);
			if (unknownWsKeys.length) {
				builder.log.warn(
					`[adapter-ws] unknown websocket option(s): ${unknownWsKeys.join(', ')} - ` +
					'not recognized by the adapter and ignored. Check the spelling against the ' +
					'documented websocket options.'
				);
			}

			// A function waiting-room template cannot be serialized into the
			// build, so it would be dropped in silence and the operator would
			// get the built-in page believing theirs was in use. The template
			// is an HTML string with {{token}} placeholders.
			const wrTemplate = websocket?.upgradeAdmission?.waitingRoom;
			if (wrTemplate && typeof wrTemplate === 'object' && typeof wrTemplate.template === 'function') {
				builder.log.warn(
					'[adapter-ws] upgradeAdmission.waitingRoom.template must now be an HTML string ' +
					'with {{queueDepth}} / {{estimatedSeconds}} / {{pollIntervalMs}} / ' +
					'{{retryAfterSeconds}} / {{admitCheckPath}} / {{appName}} / {{statusUrl}} / ' +
					'{{supportUrl}} / {{incidentId}} tokens. A function cannot be serialized ' +
					'into the build and was ignored; the built-in holding page is being used.'
				);
			}

			builder.copy(runtimeDir, out, {
				replace: {
					MANIFEST: './server/manifest.js',
					KIT_NODE: './server/kit-node.js',
					WS_HANDLER: './server/ws-handler.js',
					METRICS_REGISTRY: './server/metrics-registry.js',
					TRACING_PROVIDER: './tracing-provider.js',
					WAITING_ROOM_RENDERER: './server/waiting-room-renderer.js',
					ENV_PREFIX: serializeRuntimeLiteral(envPrefix),
					PRECOMPRESS: serializeRuntimeLiteral(precompress),
					WS_ENABLED: serializeRuntimeLiteral(!!websocket),
					WS_PATH: serializeRuntimeLiteral(wsPath),
					WS_AUTH_PATH: serializeRuntimeLiteral(wsAuthPath),
					WS_OPTIONS: serializeRuntimeLiteral(wsOpts),
					HEALTH_CHECK_PATH: serializeRuntimeLiteral(healthCheckPath),
					READINESS_CHECK_PATH: serializeRuntimeLiteral(readinessCheckPath),
					WARMUP_PATHS: serializeRuntimeLiteral(warmupPaths),
					BODY_LIMIT_RULES: serializeRuntimeLiteral(bodyLimits),
					STATIC_HEADERS: `JSON.parse(${serializeRuntimeLiteral(JSON.stringify(staticHeadersResult.headers))})`,
					STATIC_CACHE_CONTROL: serializeRuntimeLiteral(staticCacheControl),
					STATIC_DOTFILES: serializeRuntimeLiteral(staticDotfiles),
					PRIMARY_INIT: './server/primary-init.js',
					WORKERS_CONFIG: serializeRuntimeLiteral({ compute: computeWorkers })
				}
			});

			// Import discovered __-prefixed entries so they execute at startup
			if (extraEntries.length > 0) {
				const entryImports = extraEntryImports(written, tmp, extraEntries);
				const indexPath = `${out}/index.js`;
				const indexContent = readFileSync(indexPath, 'utf8');
				writeFileSync(indexPath, entryImports + '\n' + indexContent);
				builder.log.minor(`Extra entries: ${extraEntries.join(', ')}`);
			}
			// tracing.js reaches trace-context.js at the runtime root once
			// copied; in the source tree it sits one level up.
			const tracingRuntimePath = out + '/tracing.js';
			const tracingRuntimeSource = readFileSync(tracingRuntimePath, 'utf8');
			const generatedTracingRuntime = tracingRuntimeSource.replace(
				"from '../trace-context.js';",
				"from './trace-context.js';"
			);
			if (generatedTracingRuntime === tracingRuntimeSource) {
				throw new Error('Failed to rewrite the generated tracing helper import.');
			}
			writeFileSync(tracingRuntimePath, generatedTracingRuntime);
			writeFileSync(
				out + '/trace-context.js',
				readFileSync(new URL('./trace-context.js', import.meta.url), 'utf8')
			);
			// The tracing provider: the configured module is bundled through
			// esbuild (resolving SvelteKit aliases and TS) behind a wrapper that
			// validates the export shape at boot; a null stub keeps the bridge
			// import resolvable when the option is unset.
			if (tracingPath) {
				const tracingEntry = `${tmp}/tracing-provider-entry-src.js`;
				writeFileSync(
					tracingEntry,
					`import * as m from ${JSON.stringify(path.resolve(tracingPath))};\n` +
					'const pick = (ns) => ns.default ?? ns.tracing ?? ns.provider ?? null;\n' +
					'const selected = pick(m);\n' +
					"if (!selected || typeof selected.startSpan !== 'function') {\n" +
					"  throw new Error('[adapter-ws] configured tracing module must export a provider with startSpan(name, options).');\n" +
					'}\n' +
					'export default selected;\n'
				);
				await esbuildServerModule(builder, tracingEntry, out + '/tracing-provider.js');
				builder.log.minor(`Tracing provider: ${tracingPath}`);
			} else {
				writeFileSync(out + '/tracing-provider.js', 'export default null;\n');
			}

			// Per-request waiting-room renderer. A module path rather than a
			// live function for the same serialization reason as primaryInit:
			// adapter options are serialized into the build. The user's default
			// or named renderWaitingRoom export is bundled into an isolated
			// server entry; a null stub keeps the runtime bridge resolvable
			// when the feature is unused.
			const waitingRoomRendererPath =
				websocket?.upgradeAdmission?.waitingRoom &&
				typeof websocket.upgradeAdmission.waitingRoom === 'object'
					? websocket.upgradeAdmission.waitingRoom.renderer
					: null;
			if (waitingRoomRendererPath) {
				const rendererEntry = `${tmp}/waiting-room-renderer-entry-src.js`;
				writeFileSync(
					rendererEntry,
					`import * as m from ${JSON.stringify(path.resolve(waitingRoomRendererPath))};\n` +
					'const pick = (ns) => ns.default ?? ns.renderWaitingRoom ?? null;\n' +
					'export default pick(m);\n'
				);
				await esbuildServerModule(builder, rendererEntry, out + '/server/waiting-room-renderer.js');
				builder.log.minor(`Waiting-room renderer: ${waitingRoomRendererPath}`);
			} else {
				writeFileSync(out + '/server/waiting-room-renderer.js', 'export default null;\n');
			}

			// Runtime-readable identity metadata. Keep this as package/schema
			// files beside the copied runtime rather than compiling version
			// literals into JavaScript: diagnostics then report the adapter and
			// protocol artifacts that actually produced this server build.
			const metadataDir = out + '/meta/svelte-adapter-ws';
			mkdirSync(metadataDir, { recursive: true });
			writeFileSync(
				metadataDir + '/package.json',
				readFileSync(new URL('../package.json', import.meta.url), 'utf8')
			);
			writeFileSync(
				out + '/meta/protocol.schema.json',
				readFileSync(new URL('../protocol.schema.json', import.meta.url), 'utf8')
			);

			if (builder.hasServerInstrumentationFile?.()) {
				builder.instrument?.({
					entrypoint: `${out}/index.js`,
					instrumentation: `${out}/server/instrumentation.server.js`,
					module: {
						exports: ['host', 'port']
					}
				});
			}
		},

		supports: {
			read: () => true,
			instrumentation: () => true
		},

		emulate() {
			return {
				platform() {
					// Vite plugin sets this when installed. Wrap with a fresh
					// requestId per call - Kit invokes platform() once per
					// dev request, but without access to the request itself,
					// so X-Request-ID is not honoured in dev (production
					// reads the header).
					if (globalThis.__uws_dev_platform) {
						const clone = Object.create(globalThis.__uws_dev_platform);
						clone.requestId = randomUuid();
						return clone;
					}

					// No Vite plugin - if WebSocket isn't configured, that's fine
					if (!websocket) return undefined;

					// WebSocket IS configured but plugin is missing - return a
					// helpful proxy that throws only when actually used
					const msg =
						'WebSocket platform not available in dev. Add the Vite plugin to your vite.config.js:\n\n' +
						"  import ws from 'svelte-adapter-ws/vite';\n" +
						'  export default { plugins: [sveltekit(), ws()] };';
					return new Proxy(/** @type {any} */ ({}), {
						get(_, prop) {
							if (typeof prop === 'symbol' || prop === 'then') return undefined;
							throw new Error(msg);
						}
					});
				}
			};
		}
	};
}
