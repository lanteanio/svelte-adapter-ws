import { expect, it, vi } from 'vitest';
import { createCellWireCodec } from '../src/plugins/smooth/cell-codec.js';
import { createSmoothChannel } from '../src/plugins/smooth/client.js';

const options = {
	apply: (state) => state,
	initial: null,
	transport: { sendCommand() {}, async sync() { return null; } }
};

it('preserves null initial state and reports unknown wire options', () => {
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	try {
		const channel = createSmoothChannel({ ...options, wire: { state: null, comand: null } });
		channel.destroy();
		expect(warn).toHaveBeenCalledTimes(1);
		expect(warn.mock.calls[0][0]).toContain("wire.comand (did you mean 'wire.command'?)");
	} finally {
		warn.mockRestore();
	}
});

it('refuses a cadence with an overflowing timer interval', () => {
	expect(() => createSmoothChannel({ ...options, cmdRate: 1000 / 0x80000000 })).toThrow(/2147483647/);
});

it('checks the binary option before constructing the cell codec', () => {
	expect(() => createCellWireCodec({ binary: 'false' })).toThrow(/must be true or false/);
	expect(createCellWireCodec({ binary: false })).toBeNull();
});
