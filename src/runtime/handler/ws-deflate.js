// ws rejects an entire upgrade when one extension parameter is unsupported.
// Negotiate the first permessage-deflate offer. Unknown parameters and invalid
// windows do not affect the shared compressor. Preserve a legal server bound
// even when a client sends an unrelated parameter alongside it.
/** @param {import('node:http').IncomingHttpHeaders} headers */
export function normalizeDeflateOffer(headers) {
	const key = 'sec-websocket-extensions';
	const value = headers[key];
	if (typeof value !== 'string') return;
	for (const extension of value.split(',')) {
		const [name, ...params] = extension.split(';');
		if (name.trim() !== 'permessage-deflate') continue;
		let server = '';
		let client = '';
		for (const param of params) {
			const match = /^(server|client)_max_window_bits\s*=\s*(?:"(8|9|1[0-5])"|(8|9|1[0-5]))$/.exec(param.trim());
			if (!match) continue;
			const bits = match[2] ?? match[3];
			if (match[1] === 'server' && !server) server = '; server_max_window_bits=' + bits;
			if (match[1] === 'client' && !client) client = '; client_max_window_bits=' + bits;
		}
		headers[key] = 'permessage-deflate' + server + client;
		return;
	}
	delete headers[key];
}

/**
 * ws 8 resets the zlib history on FIN but keeps both native streams until the
 * socket closes. Wrap just this negotiated extension. Close the completed
 * direction before ws can start the next message, leaving the other direction
 * and intermediate fragments alone. ws still owns failure and shutdown cleanup.
 * @param {import('ws').WebSocket} socket
 */
export function releaseIdleCompression(socket) {
	const extension = /** @type {any} */ (socket)._extensions?.['permessage-deflate'];
	if (!extension) return;
	const { compress, decompress } = extension;
	if (extension.params.server_no_context_takeover) {
		extension.compress = (data, fin, done) => compress.call(extension, data, fin,
			fin ? releaseStream(extension, '_deflate', done) : done);
	}
	if (extension.params.client_no_context_takeover) {
		extension.decompress = (data, fin, done) => decompress.call(extension, data, fin,
			fin ? releaseStream(extension, '_inflate', done) : done);
	}
}

/**
 * @param {any} extension
 * @param {'_deflate'|'_inflate'} key
 * @param {(error: Error | null, data?: Buffer) => void} done
 */
function releaseStream(extension, key, done) {
	/** @param {Error | null} error @param {Buffer} [data] */
	return (error, data) => {
		const stream = extension[key];
		if (!error && stream) {
			extension[key] = null;
			stream.close();
		}
		done(error, data);
	};
}
