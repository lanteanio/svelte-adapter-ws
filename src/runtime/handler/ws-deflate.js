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
