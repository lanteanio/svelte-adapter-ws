import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import { expect, it } from 'vitest';

it('types temporary subscription failures consistently on the client and server', () => {
	const fixture = fileURLToPath(new URL('./client-denied-retry-consumer.mts', import.meta.url));
	const source = `
import type { SubscribeDenialReason as ServerReason } from 'svelte-adapter-ws';
import { connect, type SubscribeDenialReason as ClientReason } from 'svelte-adapter-ws/client';
import { connectCore } from 'svelte-adapter-ws/client/core';

const transient: ServerReason = 'INTERNAL_ERROR';
declare const serverReason: ServerReason, clientReason: ClientReason;
const incoming: ClientReason = serverReason;
const outgoing: ServerReason = clientReason;
// @ts-expect-error Custom hook text is outside the canonical denial codes.
const custom: ServerReason = 'CUSTOM';

connect({ retryDenied: [] });
connectCore({ retryDenied: ['INTERNAL_ERROR'] as const });
// @ts-expect-error Permission decisions are final.
connect({ retryDenied: ['FORBIDDEN'] });
// @ts-expect-error The built-in rate-limit policy is not configurable.
connect({ retryDenied: ['RATE_LIMITED'] });
// @ts-expect-error Duplicate entries are invalid.
connect({ retryDenied: ['INTERNAL_ERROR', 'INTERNAL_ERROR'] });
`;
	const options = {
		strict: true, noEmit: true, skipLibCheck: true,
		module: ts.ModuleKind.NodeNext, target: ts.ScriptTarget.ES2022, types: []
	};
	const host = ts.createCompilerHost(options);
	const getSource = host.getSourceFile;
	const isFixture = path => path.replaceAll('\\', '/') === fixture.replaceAll('\\', '/');
	host.getSourceFile = (path, ...args) => isFixture(path)
		? ts.createSourceFile(path, source, options.target)
		: getSource(path, ...args);
	const program = ts.createProgram([fixture], options, host);
	const diagnostics = ts.getPreEmitDiagnostics(program);
	expect(ts.formatDiagnosticsWithColorAndContext(diagnostics, {
		getCanonicalFileName: path => path, getCurrentDirectory: () => process.cwd(), getNewLine: () => '\n'
	})).toBe('');
});
