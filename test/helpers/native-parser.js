// The parser under this adapter is node's, which hands every Host to the
// adapter. So the adapter always decides, and no refusal comes from below it.
/** @returns {Promise<string | null>} The parser's refusal body, or null if routed. */
export async function nativeHostError() {
	return null;
}
