// Application errors can put arbitrary text in code, including credentials.
// Keep only known transport and module-loader codes on the console.
const CODES = new Set([
	'ECONNRESET', 'ECONNABORTED', 'EPIPE', 'ETIMEDOUT', 'ERR_STREAM_DESTROYED',
	'ERR_MODULE_NOT_FOUND', 'MODULE_NOT_FOUND', 'ENOENT', 'EACCES',
	'WS_ERR_EXPECTED_FIN', 'WS_ERR_EXPECTED_MASK', 'WS_ERR_UNEXPECTED_MASK',
	'WS_ERR_INVALID_CLOSE_CODE', 'WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH',
	'WS_ERR_INVALID_OPCODE', 'WS_ERR_INVALID_UTF8', 'WS_ERR_TOO_MANY_BUFFERED_PARTS',
	'WS_ERR_UNEXPECTED_RSV_1', 'WS_ERR_UNEXPECTED_RSV_2_3',
	'WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH', 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH'
]);

/** @param {unknown} error */
export function safeErrorCode(error) {
	try {
		const code = /** @type {any} */ (error)?.code;
		if (typeof code === 'string' && CODES.has(code)) return code;
	} catch { /* unreadable code */ }
	return 'UNKNOWN';
}
