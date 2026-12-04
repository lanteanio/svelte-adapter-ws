/** Keep the recovery decision attached to frames held beyond the resume flush. */
export function createResumeEgress(topic, sendControl, closeForRecovery, trackLateDrops) {
	let signalled = false;
	let recovering = false;
	function recover() {
		if (recovering) return;
		recovering = true;
		closeForRecovery();
	}
	function track(send, onLateDrop) {
		if (!trackLateDrops) return send(null);
		let returned = false;
		const accepted = send({ onDrop() { if (returned) onLateDrop(); } });
		returned = true;
		return accepted;
	}
	function signal() {
		if (signalled || recovering) return signalled;
		const payload = '{"topic":' + JSON.stringify('__replay:' + topic) + ',"event":"truncated","data":null}';
		signalled = track((receipt) => sendControl(payload, receipt), recover);
		return signalled;
	}
	function frame(send) {
		return track(send, () => { if (!signal()) recover(); });
	}
	return { signal, frame, recover };
}
