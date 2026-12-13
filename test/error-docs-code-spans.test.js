import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { validateErrorReference } from '../scripts/render-error-docs.js';

// Include a literal backtick and pipe. The prefix must survive both a
// CommonMark code span and the table cell containing it.
const entry = {
	id: 'ADAPTER-ERR-FIXTURE', anchor: 'adapter-err-fixture',
	event: 'runtime.fixture.failed', code: 'FIXTURE_FAILED', emission: 'thrown',
	component: null, severity: null, problemPrefix: null,
	messagePrefix: 'Invalid `mode` | rejected value',
	cause: 'Invalid mode.', consequence: 'The operation stops.',
	automaticRecovery: 'None.', nextAction: 'Choose a valid mode.',
	help: 'docs/errors.md#adapter-err-fixture', sources: ['src/testing.js']
};
const scan = {
	events: [{ event: entry.event, components: [], severities: ['error'], sources: entry.sources }],
	idKeyReferences: new Set()
};
const sample = [
	'[Client](https://github.com/lanteanio/svelte-realtime/blob/dev/docs/errors.md)',
	'[Extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/main/docs/errors.md)',
	'',
	'| ID | Code | Prefix |',
	'|---|---|---|',
	'| [ADAPTER-ERR-FIXTURE](#adapter-err-fixture) | `FIXTURE_FAILED` | ``Invalid `mode` \\| rejected value`` |',
	'',
	'- `runtime.fixture.failed` - [ADAPTER-ERR-FIXTURE](#adapter-err-fixture)',
	'',
	'<a id="adapter-err-fixture"></a>',
	'## `ADAPTER-ERR-FIXTURE`',
	'',
	'- **Sources** [Testing](../src/testing.js)',
	'- **Code** `FIXTURE_FAILED`',
	'- **Printed text** ``Invalid `mode` | rejected value``',
	'- **Cause** The requested mode is unknown.',
	'- **Impact** The call throws.',
	'- **Recovery** The application must retry.',
	'- **Action** Correct the mode and try again.',
	'- **Help** `docs/errors.md#adapter-err-fixture`'
].join('\n');

describe('the operator reference', () => {
	it('indexes every runtime failure by ID and by event or printed prefix', () => {
		const reference = readFileSync(new URL('../docs/errors.md', import.meta.url), 'utf8');
		expect(validateErrorReference(reference)).toEqual([]);
	});

	it('accepts different guidance, labels and field order with the same diagnostic facts', () => {
		expect(validateErrorReference(sample, [entry], scan)).toEqual([]);
	});

	it.each([
		['table link', '(#adapter-err-fixture)', '(#broken)', 'index link'],
		['table prefix', '``Invalid `mode` \\| rejected value``', '`Invalid `mode` \\| rejected value`', 'message prefix'],
		['event lookup', '`runtime.fixture.failed`', '`other`', 'reverse lookup'],
		['help anchor', 'id="adapter-err-fixture"', 'id="other"', 'missing help section'],
		['help prefix', '``Invalid `mode` | rejected value``', '`other`', 'missing help value'],
		['source', '(../src/testing.js)', '(../src/vite.js)', 'missing source'],
		['guidance', 'The call throws.', '', 'incomplete operator guidance']
	])('rejects a broken %s', (_, original, replacement, expected) => {
		const errors = validateErrorReference(sample.replace(original, replacement), [entry], scan);
		expect(errors.join('\n')).toContain(entry.id + ':');
		expect(errors.join('\n')).toContain(expected);
	});
});
