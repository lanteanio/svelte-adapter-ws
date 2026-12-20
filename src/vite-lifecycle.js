import { AsyncLocalStorage } from 'node:async_hooks';

// Vite can load the plugin and the application through separate module graphs.
// Only the token travels across an await. It never references the server.
const key = Symbol.for('svelte-adapter-uws.dev-lifecycle-context');
const ownerSymbol = Symbol.for('svelte-adapter-uws.dev-lifecycle-owner');

function createContext() {
	const scope = new AsyncLocalStorage();
	let id = 0;
	const scopedOwner = () => scope.getStore() ?? null;
	const ownerOf = platform => {
		try { return platform?.[ownerSymbol] ?? null; }
		catch { return null; }
	};
	const context = Object.freeze({
		ownerSymbol,
		createOwner: () => Object.freeze({ id: ++id }),
		run: (owner, callback) => scope.run(owner ?? null, callback),
		exit: callback => scope.exit(callback),
		scopedOwner,
		ownerOf,
		currentOwner: platform => scopedOwner() ?? ownerOf(platform)
	});
	Object.defineProperty(globalThis, key, { value: context, configurable: true, writable: true });
	return context;
}

export const devLifecycle = globalThis[key] ?? createContext();

const initWrites = new AsyncLocalStorage();

// Copy custom properties by descriptor so an edit never invokes an application
// getter. Built-ins and anything installed by init belong to one instance.
export function createPlatformEpoch(builtins, previous) {
	const written = new Set();
	const epoch = {
		owner: null,
		init: callback => initWrites.run(written, callback)
	};
	const target = builtins(epoch);
	Object.defineProperty(target, ownerSymbol, { get: () => epoch.owner });
	epoch.publishWireBatch = target.publishWireBatch;
	epoch.batch = target.batch;
	const keys = new Set(Reflect.ownKeys(target));
	epoch.shared = property => !keys.has(property) && !written.has(property);
	if (previous) {
		for (const property of Reflect.ownKeys(previous.platform)) {
			if (!previous.shared(property)) continue;
			Reflect.defineProperty(target, property, Reflect.getOwnPropertyDescriptor(previous.platform, property));
		}
	}
	epoch.platform = new Proxy(target, {
		defineProperty(object, property, descriptor) {
			const defined = Reflect.defineProperty(object, property, descriptor);
			if (defined && initWrites.getStore() === written) written.add(property);
			return defined;
		}
	});
	return epoch;
}
