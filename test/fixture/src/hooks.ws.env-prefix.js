export function authenticate({ request }) {
	return Response.json({ requestUrl: request.url });
}

export function open() {}
