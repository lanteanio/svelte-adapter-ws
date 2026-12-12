import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import { expect, it } from 'vitest';

it('types socket controls and plugin parameters for a strict consumer', () => {
	const fixture = fileURLToPath(new URL('./fixtures/types/socket-methods.mts', import.meta.url));
	const program = ts.createProgram([fixture], {
		module: ts.ModuleKind.NodeNext,
		target: ts.ScriptTarget.ES2022,
		strict: true,
		noEmit: true,
		skipLibCheck: true,
		types: []
	});
	const diagnostics = ts.getPreEmitDiagnostics(program);
	expect(diagnostics.map(diagnostic => ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n'))).toEqual([]);
});
