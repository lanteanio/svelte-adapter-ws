import { read } from '$app/server';
import probe from '../../read-probe.txt?url';

export function GET() {
	return read(probe);
}
