import { parentPort, workerData } from 'node:worker_threads';

const { platform } = await import(workerData.platformURL);

function run(seq) {
	const reads = [];
	const commits = [];
	const first = {
		topic: 'one', event: 'update', options: { seq: 41, relay: false },
		get data() { reads.push('data'); return 0; }
	};
	const second = {
		topic: 'two', event: 'update',
		get options() {
			reads.push('options');
			return {
				get seq() { reads.push('seq'); return seq; },
				get relay() { reads.push('relay'); return false; }
			};
		}
	};
	try {
		platform.batch([first, second], { onCommit: entry => commits.push(entry.seq) });
		return { reads, commits };
	} catch (error) {
		return { reads, commits, error: error.name, message: error.message };
	}
}

parentPort.postMessage({ invalid: run(workerData.invalid), valid: run(42) });
