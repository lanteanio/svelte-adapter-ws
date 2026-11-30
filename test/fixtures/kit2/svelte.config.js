import adapter from 'svelte-adapter-ws';

export default {
	kit: {
		adapter: adapter({
			out: 'build',
			websocket: { handler: 'src/hooks.ws.js' }
		})
	}
};
