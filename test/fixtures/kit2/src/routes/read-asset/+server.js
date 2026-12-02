import { read } from '$app/server';
import probe from '../../read-probe.txt?url';

export function GET() {
	if (probe.startsWith('data:')) {
		throw new Error('read-probe asset was inlined instead of emitted as a built file');
	}
	return read(probe);
}
