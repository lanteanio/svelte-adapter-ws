import { expect, it, vi } from 'vitest';
import { wrapWebSocket } from '../src/runtime/handler/ws-facade.js';

it('discards a partial message on overflow and never sends its suffix', () => {
	const raw = { readyState: 1, bufferedAmount: 0, send: vi.fn(), ping: vi.fn() };
	const ws = wrapWebSocket(raw, {}, { maxBackpressure: 4 });
	expect(ws.sendFirstFragment('1234')).toBe(1);
	expect(ws.sendFragment('5')).toBe(2);
	expect(ws.sendLastFragment('6')).toBe(2);
	expect(raw.send).not.toHaveBeenCalled();
	expect(ws.sendFirstFragment(new Uint8Array([0xe2]))).toBe(1);
	expect(ws.sendLastFragment(new Uint8Array([0x82, 0xac]))).toBe(1);
	expect(raw.send.mock.calls[0][0].toString()).toBe('\u20ac');
	ws.sendFirstFragment('ok');
	expect(() => ws.sendLastFragment(new Uint8Array([0xff]))).toThrow(TypeError);
	expect(raw.send).toHaveBeenCalledTimes(1);
	raw.bufferedAmount = 4;
	expect(ws.sendFirstFragment('a')).toBe(2);
	expect(ws.ping()).toBe(2);
	expect(raw.ping).not.toHaveBeenCalled();
	raw.readyState = 3;
	expect(() => ws.ping()).toThrow(/closed/);
	expect(() => ws.sendFirstFragment('a')).toThrow(/closed/);
});
