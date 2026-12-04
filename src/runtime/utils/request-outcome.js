import { REQUEST_CLOSED_DETAIL } from '../error-registry.js';

/**
 * An ended socket retains its user data, so use its transport state to
 * distinguish a request offered before close from one offered after it.
 * @param {{ getBufferedAmount(): number }} ws
 */
export function requestSendFailureDetail(ws) {
	try { ws.getBufferedAmount(); }
	catch { return REQUEST_CLOSED_DETAIL.NEVER_SENT; }
	return REQUEST_CLOSED_DETAIL.SEND_FAILED;
}
