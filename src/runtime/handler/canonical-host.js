import { canonical_host_aliases, origin, ORIGIN_SOURCE, DIRECT_ORIGIN_SOURCE, trustsOriginHeaders } from './config.js';
import { originFromHeaders } from '../utils/origin.js';
import { collectRequestHeaders, isFramingHeader } from '../utils/request-headers.js';
import { invalidHost } from '../utils/request-target.js';
import { FORBIDDEN_METHODS, send400, send405, releaseTurnIfFull } from './http-helpers.js';

export const canonicalRedirectEnabled = canonical_host_aliases.length !== 0;
const aliases = new Set(canonical_host_aliases);

/**
 * Called only when opted in, after raw target validation and before either
 * static delivery or SSR deduplication. Mounted adapter probes never enter
 * this catch-all. Header collection preserves the existing proxy trust and
 * duplicate rules; unconfigured forwarding headers cannot select an alias.
 * @param {import('node:http').ServerResponse} res
 * @param {import('node:http').IncomingMessage} req
 * @param {string} pathname
 * @param {string} query
 * @param {string} method
 * @returns {boolean} whether a response was sent
 */
export function tryCanonicalHostRedirect(res, req, pathname, query, method) {
	const headers = {};
	const ambiguous = collectRequestHeaders(req.rawHeaders, headers);
	if (ambiguous !== null || !pathname.startsWith('/') || invalidHost(headers.host)) {
		send400(res, isFramingHeader(ambiguous));
		return true;
	}
	let authority;
	try {
		const fromHeaders = originFromHeaders(headers, trustsOriginHeaders(req.socket) ? ORIGIN_SOURCE : DIRECT_ORIGIN_SOURCE);
		// Validate port range and IPv6 as well as the shared authority grammar.
		new URL(fromHeaders);
		authority = fromHeaders.slice(fromHeaders.indexOf('://') + 3).toLowerCase();
	} catch {
		send400(res);
		return true;
	}
	if (!aliases.has(authority)) return false;
	if (FORBIDDEN_METHODS.has(method)) {
		send405(res);
		return true;
	}
	res.statusCode = 308;
	res.setHeader('location', origin + pathname + (query ? '?' + query : ''));
	res.setHeader('content-length', '0');
	res.end();
	releaseTurnIfFull(res);
	return true;
}
