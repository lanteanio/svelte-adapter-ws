import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';
import uws from 'svelte-adapter-ws/vite';

export default defineConfig({
	build: {
		assetsInlineLimit: 0
	},
	plugins: [sveltekit(), uws()]
});
