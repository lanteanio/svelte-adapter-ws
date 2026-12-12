import { assertPlatformContract, PLATFORM_CONTRACT } from 'svelte-adapter-ws/platform-contract';

export function open(ws, { platform }) {
	assertPlatformContract(platform, PLATFORM_CONTRACT, { context: 'connection' });
	const members = [];
	for (const member in platform) members.push(member);
	platform.send(ws, 'contract', 'members', { members: members.sort(), requestId: platform.requestId });
}
