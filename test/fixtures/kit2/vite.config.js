import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';
import uws from 'svelte-adapter-ws/vite';

export default defineConfig({
	plugins: [sveltekit(), uws()]
});
