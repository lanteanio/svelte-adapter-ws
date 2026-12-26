// Sends one WebSocket message again and again without a pause. Started with
// fork(file, [port, message]). Reports the close code, or null after 6 seconds.
import net from 'node:net';

const [, , port, message] = process.argv;
const body = Buffer.from(message);
// Masked with zeros, which leaves the payload as it is.
const frame = Buffer.concat([Buffer.from([0x81, 0x80 | body.length, 0, 0, 0, 0]), body]);
const block = Buffer.alloc(Math.floor(2e6 / frame.length) * frame.length, frame);
const socket = net.connect(Number(port), '127.0.0.1');
let tail = Buffer.alloc(0);
const done = (code) => { process.send(code); process.disconnect(); process.exit(0); };
socket.on('error', () => {});
socket.on('data', (data) => {
	tail = Buffer.concat([tail.subarray(-32), data]);
	const reason = tail.indexOf('event loop held');
	if (reason >= 2) done(tail.readUInt16BE(reason - 2));
});
socket.once('data', function send() {
	if (!socket.destroyed) socket.write(block, (error) => { if (!error) send(); });
});
socket.write(`GET /ws HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nOrigin: http://127.0.0.1:${port}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n`);
setTimeout(done, 6000, null);
