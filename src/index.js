import { serverModuleEntry, serverModuleOptions } from './server-module.js';
import { randomUuid } from './runtime/runtime.js';
import { normalizeBodyLimits } from './runtime/utils/body-limits.js';
import { existsSync, lstatSync, realpathSync, statSync, readFileSync, writeFileSync, mkdirSync, readdirSync } from 'node:fs';
import * as zlib from 'node:zlib';
import { readFile } from 'node:fs/promises';
import { createRequire, isBuiltin } from 'node:module';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { rollup } from 'rollup';
import { nodeResolve } from '@rollup/plugin-node-resolve';
import commonjs from '@rollup/plugin-commonjs';
import json from '@rollup/plugin-json';
import { normalizeStaticCacheControl, normalizeStaticHeaders, renderDynamicEnv, renderStaticEnv, serializeRuntimeLiteral, viteCliMode } from './build-config.js';
import { writeAndCloseRollupBundle, extraEntryImports, discoverExtraEntries } from './build-rollup-lifecycle.js';
import { directoryOptionWarning, kitAliases, resolveAliasedModule } from './module-option.js';
import { listExcludedDotPaths } from './static-scan.js';
import {
	assertWireSubscribeAuthorization,
	assertProtectiveNumber,
	assertSharedOptionValues,
	assertEgressSection,
	describeUnknownOptionKeys,
	assertUpgradeLimits,
	computeWorkerCount,
	DEFAULT_MAX_PAYLOAD_LENGTH
} from './config-guards.js';
import { KNOWN_WEBSOCKET_OPTION_KEYS, unknownWebsocketOptionKeys } from './websocket-option-keys.js';
export { KNOWN_WEBSOCKET_OPTION_KEYS, unknownWebsocketOptionKeys };
export { KNOWN_NESTED_WEBSOCKET_OPTION_KEYS } from './websocket-option-keys.js';
import { normalizeMessageAdmission } from './runtime/utils/message-admission.js';
import { compileAccessibleWaitingRoomTemplate } from './runtime/utils/waiting-room-template.js';
import { assertMountPath, assertDistinctMounts } from './runtime/utils/mount-path.js';
import { describeValue } from './runtime/utils/option-values.js';
import { DEFAULT_CLOSE_DRAIN_TIMEOUT_MS } from './runtime/handler/ws-close.js';

const runtimeDir = fileURLToPath(new URL('./runtime', import.meta.url).href);

/**
 * Resolve a build-time host module (`esbuild` or `vite`) from the adapter
 * graph first, then from the consumer project root so strict pnpm / Yarn
 * PnP installs without hoisted devDependencies still resolve it cleanly.
 *
 * @param {string} specifier
 * @param {string} rootDir
 */
export async function resolveHostModule(specifier, rootDir) {
	const escaped = specifier.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
	const missingTarget = new RegExp(`(?:Cannot find (?:package|module) ['"]${escaped}['"]|tried to access ${escaped}(?![\\w@/.-]))`);
	const matchesSpecifier = (err) => {
		const missing = err?.code === 'ERR_MODULE_NOT_FOUND'
			|| err?.code === 'MODULE_NOT_FOUND'
			|| err?.pnpCode === 'UNDECLARED_DEPENDENCY';
		return missing && typeof err?.message === 'string' && missingTarget.test(err.message);
	};
	try {
		return await import(specifier);
	} catch (error) {
		if (!matchesSpecifier(error)) throw error;
		let resolved;
		try {
			const hostRequire = createRequire(path.join(rootDir, 'package.json'));
			resolved = hostRequire.resolve(specifier);
		} catch (fallbackError) {
			if (!matchesSpecifier(fallbackError)) throw fallbackError;
			return null;
		}
		const mod = await import(pathToFileURL(resolved).href);
		// This fallback resolves as require() does. Vite 5 answers with its CommonJS
		// entry, and Node finds most of its functions on the default export only.
		return mod.default && typeof mod.default === 'object' ? { ...mod.default, ...mod } : mod;
	}
}

const VITE_WS_CONFIG_HINT =
	'Keep your adapter options and add uws() after sveltekit(...) in vite.config.ts. For a minimal WebSocket setup, use this configuration.\n' +
	"  import adapter from 'svelte-adapter-ws';\n" +
	"  import { sveltekit } from '@sveltejs/kit/vite';\n" +
	"  import uws from 'svelte-adapter-ws/vite';\n" +
	'  export default { plugins: [sveltekit({ adapter: adapter({ websocket: true }) }), uws()] };\n' +
	'For a SvelteKit 2 project with adapter options in svelte.config.js, keep sveltekit() without arguments.';

// Empty default WebSocket handler - subscribe/unsubscribe is handled by the
// runtime for ALL messages regardless of user handler.
const DEFAULT_WS_HANDLER = '// Built-in: subscribe/unsubscribe handled by the runtime\n';

/**
 * Family websocket options whose lanes have not shipped here. A config that
 * sets one expects behavior this build cannot deliver, so the build refuses
 * loudly - a protection knob that silently does nothing is worse than an
 * error at the only moment anyone is watching.
 */
const UNSHIPPED_WEBSOCKET_KEYS = [];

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
	assertUpgradeLimits(websocket, key => `websocket.${key}`);
	assertProtectiveNumber(websocket, 'maxPayloadLength', 'websocket.maxPayloadLength', {
		allowZero: false,
		ceiling: 0x7fffffff,
		zeroMeans:
			'ws reads maxPayload 0 as UNLIMITED, the opposite of a zero-byte ceiling. ' +
			'Raise the limit instead.'
	});
	assertProtectiveNumber(websocket, 'idleTimeout');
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
		// An explicit false declares that every topic is public.
		wireSubscribeStated: websocket?.authorizeWireSubscribe !== undefined,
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
	'tracing', 'trustTraceparent', 'staticHeaders', 'staticCacheControl', 'staticDotfiles', 'staticLastModified', 'websocket',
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
 * @returns {{ source: string, absolute: string | null, configured: string | null, from: string } | null}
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
			configured: typeof parsed.configured === 'string' && parsed.configured ? parsed.configured : null,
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
 * @param {{ source: string, absolute?: string | null, configured?: string | null, from: string } | null} origin - what the plugin recorded
 * @param {{ warn: (msg: string) => void }} log - builder.log
 * @param {import('./module-option.js').KitAliases | null} [aliases] - the app's SvelteKit aliases the option may be written with
 */
export function assertBundledHandlerMatches(handler, origin, log, aliases = null) {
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

	if (origin.configured === handler) return;
	if (samePath(resolveAliasedModule(handler, aliases) ?? handler, origin.absolute ?? origin.source)) return;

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
 * @param {import('./module-option.js').KitAliases | null} [aliases] - the app's SvelteKit aliases the option may be written with
 */
export function assertBundledMetricsMatches(metrics, origin, log, aliases = null) {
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

	if (origin.source === metrics) return;
	if (samePath(resolveAliasedModule(metrics, aliases) ?? metrics, origin.absolute ?? origin.source)) return;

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
 * Hand Rollup the source maps Vite wrote, so the maps of the bundle name the
 * files of the application. Rollup does not read a map next to its input.
 * The copy in `copied` keeps its relative paths or not depending on the
 * SvelteKit version, so the map comes from beside the original. Without a
 * usable map the module is loaded as it is.
 *
 * Only files of the application keep their text in the map. SvelteKit writes the
 * values of private variables into modules it generates, also of variables the
 * bundle does not contain.
 *
 * @param {string} copied the server output copied for bundling
 * @param {string} original the server output Vite wrote
 * @returns {import('rollup').Plugin}
 */
function viteSourceMaps(copied, original) {
	const generated = path.dirname(path.resolve(copied)) + path.sep;
	/** @param {string | null} name */
	const ownText = name => name !== null && !name.startsWith(generated) && existsSync(name);
	return {
		name: 'adapter-ws:vite-source-maps',
		async load(id) {
			const file = path.relative(path.resolve(copied), id);
			if (id.startsWith('\0') || file.startsWith('..') || path.isAbsolute(file)) return null;
			const source = path.resolve(original, file);
			try {
				const [json, code, written] = await Promise.all([source + '.map', id, source].map(name => readFile(name, 'utf8')));
				const map = JSON.parse(json);
				if (typeof map.mappings !== 'string' || code !== written) return null;
				const base = path.resolve(path.dirname(source), map.sourceRoot ?? '');
				const sources = map.sources.map(name => name && path.resolve(base, name));
				const sourcesContent = map.sourcesContent?.map((text, i) => ownText(sources[i]) ? text : null);
				return { code, map: { ...map, sourceRoot: undefined, sources, sourcesContent } };
			} catch {
				return null;
			}
		}
	};
}

/**
 * Bundle a user-authored server module (the ws-handler fallback) through
 * esbuild, resolving SvelteKit aliases ($lib, kit.alias) and the $env / $app
 * virtual modules the way the app's own build would.
 *
 * @param {import('@sveltejs/kit').Builder} builder
 * @param {string} entry - path to the user module to bundle
 * @param {string} outfile - destination in the build temp dir
 * @param {import('./module-option.js').KitAliases} aliases
 */
async function esbuildServerModule(builder, entry, outfile, aliases) {
	const flatConfig = !!builder.config.paths;
	const kitConfig = flatConfig ? builder.config : builder.config.kit;
	const hostRoot = aliases.base || process.cwd();
	const esbuild = await resolveHostModule('esbuild', hostRoot);
	if (!esbuild) {
		throw new Error(
			'Bundling server modules without esbuild requires the Vite plugin.\n' + VITE_WS_CONFIG_HINT
		);
	}
	const viteMod = await resolveHostModule('vite', hostRoot);
	const publicPrefix = kitConfig.env?.publicPrefix ?? 'PUBLIC_';
	const privatePrefix = kitConfig.env?.privatePrefix ?? '';
	// Like SvelteKit, resolve env.dir from the working directory.
	const envDir = path.resolve(kitConfig.env?.dir ?? '');
	const allEnv = viteMod && typeof viteMod.loadEnv === 'function'
		? viteMod.loadEnv(viteCliMode(), envDir, '')
		: { ...process.env };
	const version = kitConfig.version?.name ?? '';
	/** @type {Record<string, string>} */
	const aliasMap = aliases.lib ? { '$lib': path.resolve(aliases.base || process.cwd(), aliases.lib) } : {};
	for (const [key, value] of Object.entries(kitConfig.alias ?? {})) {
		const name = key.endsWith('/*') ? key.slice(0, -2) : key;
		if (typeof value !== 'string' || name in aliasMap) continue;
		const target = value.replaceAll('\\', '/');
		aliasMap[name] = path.resolve(aliases.base || process.cwd(), target.endsWith('/*') ? target.slice(0, -2) : target);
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
				build.onResolve({ filter: /^\$(env|app)\// }, (args) => {
					if (flatConfig) {
						throw new Error(
							'SvelteKit 3 virtual imports in server modules require the Vite plugin. ' +
							"Add uws() from 'svelte-adapter-ws/vite' after sveltekit(...) in vite.config.ts.\n" +
							`${path.relative(hostRoot, args.importer)} imports ${args.path}.`
						);
					}
					return { path: args.path, namespace: 'sveltekit' };
				});
				build.onLoad({ filter: /.*/, namespace: 'sveltekit' }, (args) => {
					if (args.path === '$app/environment') {
						return { contents: `export const dev = false;\nexport const building = false;\nexport const version = ${JSON.stringify(version)};` };
					}
					const isPublic = args.path.includes('/public');
					const isStatic = args.path.includes('/static');
					const [allowed, disallowed] = isPublic ? [publicPrefix, privatePrefix] : [privatePrefix, publicPrefix];
					if (!isStatic) {
						return { contents: isPublic || privatePrefix ? renderDynamicEnv(allowed, disallowed) : 'export const env = process.env;' };
					}
					return { contents: renderStaticEnv(allEnv, allowed, disallowed, isPublic, message => builder.log.warn(message)) };
				});
			}
		}]
	});
}

const OUTPUT_HELP = "out must be a non-empty path to a dedicated directory (e.g. 'build'), separate from the project root, its parents and its source, .git and node_modules folders.";

/** @param {string} directory @param {string} root */
function assertSeparateOutput(directory, root) {
	if (directory === path.parse(directory).root) throw new Error(OUTPUT_HELP);
	const relative = path.relative(directory, root);
	if (!path.isAbsolute(relative) && relative !== '..' && !relative.startsWith('..' + path.sep)) {
		throw new Error(OUTPUT_HELP);
	}
}

/**
 * Whether a switch holds text that does not say "on". A switch is otherwise
 * read by its truthiness, which is right for an empty variable or a
 * conditional `null` but would turn the feature on for 'false'.
 *
 * @param {unknown} value
 */
function unclearSwitch(value) {
	return typeof value === 'string' && value !== '' && !/^\s*(?:true|1|yes|on)\s*$/i.test(value);
}

/**
 * One directory can have several paths that share no text, such as `C:\app`,
 * `\\localhost\C$\app` and a mapped drive. Its file id is the same under all
 * of them.
 * @param {string} directory
 * @param {string} root
 */
function assertDifferentDirectory(directory, root) {
	const { dev, ino } = statSync(directory, { bigint: true });
	// Some network file systems report 0 for every file.
	if (ino === 0n) return;
	for (let at = root; ; at = path.dirname(at)) {
		let info;
		// A parent that may be passed through but not read is not compared.
		try { info = statSync(at, { bigint: true }); } catch {}
		if (info?.ino === ino && info.dev === dev) throw new Error(OUTPUT_HELP);
		if (at === path.dirname(at)) return;
	}
}

/** @param {unknown} value */
function outputDirectory(value) {
	if (typeof value !== 'string' || !value.trim() || value.includes('\0')) throw new Error(OUTPUT_HELP);
	assertSeparateOutput(path.resolve(value), process.cwd());
	return value;
}

/**
 * The path a directory really has, in the case it really has.
 * @param {string} directory
 */
function realDirectory(directory) {
	try {
		return realpathSync.native(directory);
	} catch (error) {
		// Some Windows drives, RAM disks for one, do not support the native call.
		if (error.code !== 'EISDIR') throw error;
		return realpathSync(directory);
	}
}

/**
 * Relative output follows the process working directory, even if Vite was
 * started from a workspace root. An existing directory is removed first, so
 * its real path must not hold the project either, however it was spelled or
 * linked. A link in its place is only unlinked, which leaves its target alone.
 * @param {string} root
 * @param {string} directory
 * @param {string[]} sources files and folders of the project that must survive, from its root
 */
function resolveOutputDirectory(root, directory, sources) {
	const out = path.resolve(directory);
	assertSeparateOutput(out, root);
	for (const source of sources) assertSeparateOutput(out, path.resolve(root, source));
	const entry = lstatSync(out, { throwIfNoEntry: false });
	if (entry && !entry.isSymbolicLink()) {
		const target = realDirectory(out);
		const project = realDirectory(root);
		for (const used of [realDirectory(process.cwd()), project]) {
			assertSeparateOutput(target, used);
			assertDifferentDirectory(out, used);
		}
		for (const source of sources) assertSeparateOutput(target, path.resolve(project, path.relative(root, path.resolve(root, source))));
	}
	return out;
}

/**
 * Scan a bundled WS handler for `upgradeResponse(..., { 'set-cookie': ... })`
 * usage. Emits a loud warning at build time because Cloudflare Tunnel and some
 * other strict edge proxies silently drop WebSocket connections whose 101
 * response carries Set-Cookie - symptom is 1006 TCP FIN immediately after
 * open fires server-side. The recommended fix is the `authenticate` hook.
 *
 * @param {string} source
 * @returns {boolean}
 */
function detectSetCookieOnUpgrade(source) {
	// Scan each upgradeResponse( call for a 'set-cookie' / "Set-Cookie" literal
	// inside its arguments. Works against bundler output (esbuild/rollup/Vite),
	// which preserves these as literals even after minification rewrites the
	// surrounding identifiers.
	const re = /upgradeResponse\s*\(/gi;
	let match;
	while ((match = re.exec(source)) !== null) {
		// Walk forward matching parens to find the end of the call
		let depth = 1;
		let i = match.index + match[0].length;
		let inStr = '';
		let esc = false;
		for (; i < source.length && depth > 0; i++) {
			const c = source[i];
			if (esc) { esc = false; continue; }
			if (inStr) {
				if (c === '\\') esc = true;
				else if (c === inStr) inStr = '';
				continue;
			}
			if (c === '"' || c === "'" || c === '`') { inStr = c; continue; }
			if (c === '(') depth++;
			else if (c === ')') depth--;
		}
		const args = source.slice(match.index + match[0].length, i - 1);
		if (/['"`]\s*set-cookie\s*['"`]/i.test(args)) return true;
	}
	return false;
}

/** @type {import('./index.js').default} */
export default function (opts = {}) {
	const { out: output = 'build', precompress: compress = true, envPrefix = '', healthCheckPath = '/healthz', readinessCheckPath = '/readyz' } = opts;
	const directory = outputDirectory(output);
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
				`(e.g. ['/', '/dashboard']). The array contains an entry that is not an absolute pathname string.`
			);
		}
		warmupPaths = warmupOption.paths.slice();
	} else {
		throw new Error(
			`warmup must be true, false, or an object like { paths: ['/'] }, got ${describeValue(warmupOption)}.`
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
	const { trustTraceparent = 'always' } = opts;
	if (!['always', 'proxy', 'never'].includes(trustTraceparent)) {
		throw new Error("trustTraceparent must be 'always', 'proxy' or 'never'.");
	}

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
				`got ${describeValue(readinessCheckPath)}.`
			);
		}
		assertMountPath('readinessCheckPath', readinessCheckPath);
		if (healthCheckPath !== false && readinessCheckPath === healthCheckPath) {
			throw new Error(
				`readinessCheckPath must differ from healthCheckPath - ` +
				`liveness and readiness are distinct probes (a readiness 503 during drain must not trip a liveness restart).`
			);
		}
	}

	if (unclearSwitch(compress)) {
		throw new Error(
			`precompress must be a boolean - got ${describeValue(compress)}. ` +
			'Convert an environment setting explicitly, e.g. process.env.PRECOMPRESS === "true".'
		);
	}
	const precompress = Boolean(compress);

	const ws = opts.websocket;
	if (unclearSwitch(ws)) {
		throw new Error(
			`websocket must be a boolean or an options object - got ${describeValue(ws)}. ` +
			'Convert an environment setting explicitly, e.g. process.env.WEBSOCKET === "true".'
		);
	}
	const websocket = !ws ? null : typeof ws === 'object' || typeof ws === 'function' ? /** @type {any} */ (ws) : {};

	// Validate `staticHeaders` eagerly so a misshaped value fails before any
	// build work. The reserved-key warning needs builder.log, so it is emitted
	// inside adapt(); the throw-on-bad-shape path runs here at factory time.
	const staticHeadersResult = normalizeStaticHeaders(opts.staticHeaders);
	const staticCacheControl = normalizeStaticCacheControl(opts.staticCacheControl);

	if (opts.staticLastModified !== undefined && typeof opts.staticLastModified !== 'boolean') {
		throw new Error('staticLastModified must be a boolean.');
	}
	const staticLastModified = opts.staticLastModified ?? false;

	if (opts.staticDotfiles !== undefined && typeof opts.staticDotfiles !== 'boolean') {
		throw new Error(
			`staticDotfiles must be a boolean - got ${describeValue(opts.staticDotfiles)}. ` +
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
				`(e.g. './src/lib/server/waiting-room.js') - got ${describeValue(waitingRoomRenderer)}.`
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
				`got ${describeValue(websocket.handler)}.`
			);
		}
	}

	// Every path the adapter mounts, checked when the config is read so a
	// misspelled mount fails `vite dev` and the build alike, before any bundling.
	const wsPath = websocket?.path ?? '/ws';
	if (typeof wsPath !== 'string' || wsPath[0] !== '/') {
		throw new Error(`websocket.path must start with '/' and be a path string - got ${describeValue(wsPath)}.`);
	}
	const wsAuthPath = websocket?.authPath ?? '/__ws/auth';
	if (typeof wsAuthPath !== 'string' || wsAuthPath[0] !== '/') {
		throw new Error(`websocket.authPath must start with '/' and be a path string - got ${describeValue(wsAuthPath)}.`);
	}
	if (wsAuthPath === wsPath) {
		throw new Error('websocket.authPath must differ from websocket.path.');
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
				`got ${describeValue(adminPath)}.`
			);
		}
		adminPath = adminPath.replace(/\/+$/, '');
		if (adminPath === '') {
			throw new Error(
				`websocket.adminPath cannot be '/' or empty - use a non-root prefix like '/__realtime', or false to disable.`
			);
		}
		if (adminPath === wsPath || adminPath === wsAuthPath) {
			throw new Error('websocket.adminPath must differ from websocket.path and websocket.authPath.');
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
	const computeWorkers = computeWorkerCount(websocket?.workers, 'websocket.workers', envPrefix);

	const serverModules = {
		'tracing-provider': tracingPath,
		'waiting-room-renderer': websocket?.upgradeAdmission?.waitingRoom?.renderer,
		'primary-init': websocket?.primaryInit
	};

	// SvelteKit 3 resolves alias targets from the Vite root, which its builder
	// does not expose. The plugin the adapter contributes records it.
	let viteRoot = null;

	// Whether Vite runs a dev server, from its own resolved configuration. Only
	// SvelteKit 3 installs the plugin below; null leaves the question to the
	// tracker.
	/** @type {boolean | null} */
	let devServer = null;

	// SvelteKit 2 installs a fresh feature tracker before its dev server calls
	// emulate(), and none for preview or prerendering. Compare by identity
	// because preview can follow a dev server in the same process.
	let previousDevTracker = globalThis.__SVELTEKIT_TRACK__;

	return {
		name: 'adapter-ws',

		// SvelteKit 3 places adapter plugins in the app's Vite configuration;
		// SvelteKit 2 ignores this. Vite passes `isPreview` on ConfigEnv in
		// `config()` (not on ResolvedConfig in `configResolved()`), so capture
		// the mode there and reinforce it in `configurePreviewServer()`.
		vite: {
			plugins: [{
				name: 'adapter-ws:root',
				config(_userConfig, env) {
					devServer = env?.command === 'serve' && env?.isPreview !== true;
				},
				configResolved(config) {
					viteRoot = config.root;
					if (devServer === null) {
						devServer = config.command === 'serve' && config.isPreview !== true;
					}
				},
				configurePreviewServer() {
					devServer = false;
				}
			}]
		},

		serverModules,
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
		websocketAuthorizeWireSubscribe: websocket?.authorizeWireSubscribe,
		// A socket from the HTML is silent until the client has loaded, and a
		// server with this limit closes a silent one for good.
		websocketEarlyConnection: websocket !== null && websocket.earlyConnection !== false &&
			!(websocket.upgradeAdmission?.firstMessageTimeoutMs > 0),

		// Same contract for the metrics registry. The plugin emits the module as
		// a chunk of the app's own SSR build, which is what makes the registry
		// ONE instance: Rollup dedupes the module between this entry and every
		// route that imports it, so `platform.metrics` and an app-graph import
		// read the same object. The adapter's esbuild fallback cannot do that -
		// a separate bundle is a separate instance by construction.
		websocketMetrics: websocket?.metrics ?? null,

		async adapt(builder) {
			const flatConfig = !!builder.config.paths;
			const kitConfig = flatConfig ? builder.config : builder.config.kit;
			const aliases = kitAliases(kitConfig, flatConfig, viteRoot ?? undefined);
			const moduleOptionPath = (specifier) => resolveAliasedModule(specifier, aliases) ?? path.resolve(specifier);
			const tmp = builder.getBuildDirectory('adapter-ws');

			const out = resolveOutputDirectory(viteRoot ?? process.cwd(), directory, [
				'.git', 'node_modules', kitConfig.outDir, ...Object.values(kitConfig.files ?? {}), ...Object.values(kitConfig.files?.hooks ?? {})
			].filter(source => typeof source === 'string'));
			builder.rimraf(out);
			builder.rimraf(tmp);
			builder.mkdirp(tmp);

			builder.log.minor('Copying assets');
			builder.writeClient(`${out}/client${kitConfig.paths.base}`);
			builder.writePrerendered(`${out}/prerendered${kitConfig.paths.base}`);
			// Copy before anything here takes long. In watch mode SvelteKit 2 does not
			// wait for the adapter and removes its server output while the assets are compressed.
			builder.writeServer(tmp);

			if (precompress) {
				builder.log.minor('Compressing assets');
				await Promise.all([
					builder.compress(`${out}/client`),
					builder.compress(`${out}/prerendered`)
				]);
				if (typeof zlib.zstdCompressSync === 'function') {
					const zstdOpts = zlib.constants.ZSTD_c_compressionLevel !== undefined
						? { params: { [zlib.constants.ZSTD_c_compressionLevel]: 15 } }
						: undefined;
					const compressZstdDir = (dir) => {
						let entries;
						try { entries = readdirSync(dir, { withFileTypes: true }); } catch { return; }
						for (const entry of entries) {
							const full = path.join(dir, entry.name);
							if (entry.isDirectory()) {
								compressZstdDir(full);
								continue;
							}
							if (!entry.isFile() || entry.name.endsWith('.br') || entry.name.endsWith('.gz') || entry.name.endsWith('.zst')) continue;
							// Mirror SvelteKit's compressibility selection: write `.zst` beside
							// assets that builder.compress() already deemed worth compressing.
							if (!existsSync(full + '.br') && !existsSync(full + '.gz')) continue;
							if (lstatSync(full + '.zst', { throwIfNoEntry: false })) continue;
							const raw = readFileSync(full);
							const compressed = zlib.zstdCompressSync(raw, zstdOpts);
							if (compressed.byteLength < raw.byteLength) {
								writeFileSync(full + '.zst', compressed, { flag: 'wx' });
							}
						}
					};
					compressZstdDir(`${out}/client`);
					compressZstdDir(`${out}/prerendered`);
				}
			}

			builder.log.minor('Building server');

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
					assertBundledHandlerMatches(websocket.handler, origin, builder.log, aliases);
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
						const resolvedHandler = moduleOptionPath(handlerFile);
						if (!existsSync(resolvedHandler) && (handlerFile.startsWith('./') || handlerFile.startsWith('../'))) {
							throw new Error(
								`[adapter-ws] WebSocket handler ${JSON.stringify(handlerFile)} does not exist.`
							);
						}
						const handlerWarning = directoryOptionWarning('websocket.handler', resolvedHandler);
						if (handlerWarning) builder.log.warn(handlerWarning);
						// Bundle through esbuild to resolve SvelteKit aliases and TS.
						await esbuildServerModule(builder, resolvedHandler, `${tmp}/ws-handler.js`, aliases);
						builder.log.minor(`WebSocket handler: ${handlerFile} (esbuild fallback)`);
						builder.log.warn(
							'Add the Vite plugin to share modules between hooks.ws and the server bundle.\n' +
							VITE_WS_CONFIG_HINT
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
				assertBundledMetricsMatches(metricsPath, readMetricsOrigin(tmp), builder.log, aliases);
				builder.log.minor('Metrics registry: built by Vite plugin (one instance, shared with the app graph)');
			} else if (metricsPath) {
				const resolvedMetrics = moduleOptionPath(metricsPath);
				const metricsWarning = directoryOptionWarning('websocket.metrics', resolvedMetrics);
				if (metricsWarning) builder.log.warn(metricsWarning);
				const metricsEntry = `${tmp}/metrics-entry-src.js`;
				writeFileSync(metricsEntry, serverModuleEntry('metrics-registry', resolvedMetrics));
				await esbuildServerModule(builder, metricsEntry, `${tmp}/metrics-registry.js`, aliases);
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
					"platform.metrics, or add the adapter's Vite plugin (import uws from " +
					"'svelte-adapter-ws/vite') so the registry is bundled into the app graph " +
					'as one shared instance.'
				);
			} else {
				writeFileSync(`${tmp}/metrics-registry.js`, 'export default null;\n');
			}

			// Each module has its own entry. In particular, the supervisor must
			// be able to load primaryInit without evaluating hooks.ws.
			for (const [name, option] of Object.entries(serverModuleOptions)) {
				const source = serverModules[name];
				const outfile = `${tmp}/${name}.js`;
				if (!source) {
					writeFileSync(outfile, 'export default null;\n');
					continue;
				}
				const file = moduleOptionPath(source);
				if (existsSync(outfile)) {
					const origin = readEmittedOrigin(`${tmp}/${name}.origin.json`);
					if (!origin?.absolute || !samePath(file, origin.absolute)) {
						throw new Error(`${option} names '${source}', but the emitted ${name} entry could not be matched to that module.`);
					}
					builder.log.minor(`${option}: built by Vite plugin`);
				} else {
					const entry = `${tmp}/${name}-entry-src.js`;
					writeFileSync(entry, serverModuleEntry(name, file));
					await esbuildServerModule(builder, entry, outfile, aliases);
					builder.log.minor(`${option}: ${source}`);
				}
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
				'primary-init': `${tmp}/primary-init.js`,
				'tracing-provider': `${tmp}/tracing-provider.js`,
				'waiting-room-renderer': `${tmp}/waiting-room-renderer.js`
			};

			if (builder.hasServerInstrumentationFile?.()) {
				input['instrumentation.server'] = `${tmp}/instrumentation.server.js`;
				if (typeof builder.createInstrumentationInitializer === 'function') {
					input['instrumentation-init'] = builder.createInstrumentationInitializer({
						outputDirectory: `${tmp}/instrumentation`,
						serverDirectory: tmp
					});
				}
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
					...Object.keys(pkg.dependencies || {}).map((d) =>
						d.length === 0 ? /(?!)/ : new RegExp(`^${d.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}(\\/.*)?$`)
					),
					// the transport library stays external - it is this adapter's
					// own runtime dependency and ships with it
					/^ws$/
				],
				plugins: [
					// Absent on the builders of older SvelteKit releases.
					...(builder.getServerDirectory ? [viteSourceMaps(tmp, builder.getServerDirectory())] : []),
					// The resolver below does not know modules that exist only with their prefix, such as node:sqlite.
					{ name: 'node-builtins', resolveId: (id) => id.startsWith('node:') && isBuiltin(id) ? { id, external: true } : null },
					nodeResolve({
						preferBuiltins: true,
						exportConditions: ['node']
					}),
					commonjs({ strictRequires: true }),
					json()
				]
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
					'handler and cannot be overridden (content-type, content-encoding, ' +
					'transfer-encoding, etag, cache-control, vary, accept-ranges, ...). Use ' +
					'staticCacheControl for path-specific cache policies. Every other header is ' +
					'applied, provided its name is an RFC 9110 token and its value carries no control character.'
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

			// Scan the bundled WS handler for `upgradeResponse(..., { 'set-cookie': ... })`
			// and warn loudly. Cloudflare Tunnel and some other strict edge proxies
			// silently close WebSocket connections whose 101 response carries
			// Set-Cookie (1006 TCP FIN immediately after the server-side open fires).
			if (websocket && existsSync(`${tmp}/ws-handler.js`)) {
				try {
					const handlerSrc = readFileSync(`${tmp}/ws-handler.js`, 'utf8');
					if (detectSetCookieOnUpgrade(handlerSrc)) {
						builder.log.warn(
							'[adapter-ws] Your upgrade() hook attaches Set-Cookie to the 101 response ' +
							'via upgradeResponse(). This fails silently behind Cloudflare Tunnel, ' +
							"Cloudflare's proxy, and some other strict edge proxies: the WebSocket " +
							'opens, then closes with code 1006 before any frames are exchanged.\n' +
							'\n' +
							'Migrate to the `authenticate` hook to refresh session cookies over a ' +
							'normal HTTP response that works behind every proxy:\n' +
							'\n' +
							'  export function authenticate({ cookies }) {\n' +
							"    const session = validateSession(cookies.get('session'));\n" +
							'    if (!session) return false;\n' +
							"    cookies.set('session', renewSession(session), { httpOnly: true, secure: true, sameSite: 'lax', path: '/' });\n" +
							'  }\n' +
							'\n' +
							'Then opt in from the client: connect({ auth: true }).\n' +
							'This warning is safe to ignore if you do not deploy behind Cloudflare.'
						);
					}
				} catch {
					// Scanner is best-effort; ignore IO errors
				}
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
					STATIC_LAST_MODIFIED: serializeRuntimeLiteral(staticLastModified),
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
			// Keep the runtime bridge independent of the application's output layout.
			writeFileSync(out + '/tracing-provider.js', "export { default } from './server/tracing-provider.js';\n");
			writeFileSync(out + '/tracing-bridge.js',
				"export { default as tracingProvider } from './tracing-provider.js';\n" +
				`export const trustTraceparent = ${JSON.stringify(trustTraceparent)};\n`
			);
			// The copied runtime lives in the app, but only the adapter declares
			// parse5. Anchor the generated import there, including on strict
			// installs where transitive dependencies are not hoisted. A deployed
			// build can also supply parse5 directly without the build adapter. A
			// server without a waiting room never loads it.
			writeFileSync(
				out + '/utils/html-parser.js',
				"import { createRequire } from 'node:module';\n" +
				"import { pathToFileURL } from 'node:url';\n" +
				'export let parse;\n' +
				'export async function loadHtmlParser() {\n' +
				'\tlet adapter;\n' +
				"\ttry { adapter = createRequire(import.meta.resolve('svelte-adapter-ws/package.json')); }\n" +
				"\tcatch (error) { if (error.code !== 'ERR_MODULE_NOT_FOUND' && error.code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') throw error; }\n" +
				"\t({ parse } = await import(adapter ? pathToFileURL(adapter.resolve('parse5')).href : 'parse5'));\n" +
				'}\n'
			);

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
					...(input['instrumentation-init'] ? { initializer: `${out}/server/instrumentation-init.js` } : {}),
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
			const tracker = globalThis.__SVELTEKIT_TRACK__;
			const dev = devServer ?? (typeof tracker === 'function' && tracker !== previousDevTracker);
			previousDevTracker = tracker;
			return {
				platform() {
					if (!globalThis.__uws_dev_platform) {
						// No plugin. SvelteKit also asks while prerendering and in
						// preview, where a hook's `event.platform?.requestId` must
						// not fail the build: the hint is for the dev server alone,
						// and when the mode is unclear it stays away.
						if (!websocket || !dev) return undefined;
						const msg = 'WebSocket platform not available in dev. Add the Vite plugin.\n' + VITE_WS_CONFIG_HINT;
						return new Proxy(/** @type {any} */ ({}), {
							get(_, prop) {
								if (typeof prop === 'symbol' || prop === 'then') return undefined;
								throw new Error(msg);
							}
						});
					}

					// The plugin's platform, in preview as well: it has no
					// connections there, but a route that publishes keeps working.
					// Kit does not pass request headers here, so only the built
					// server can honour X-Request-ID on HTTP requests.
					const clone = Object.create(globalThis.__uws_dev_platform);
					clone.requestId = randomUuid();
					return clone;
				}
			};
		}
	};
}
