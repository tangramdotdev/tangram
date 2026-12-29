use ../../util/test.nu *

# A process on a remote runner that passes one file to many children should make the server examine a number of permissions that is linear in the number of children.
let path = artifact {
	tangram.ts: '
		export const create = (count: number) => tg.file(`input ${count}`);
		export const echo = (file: tg.File, index: number) => file;
		export default async (count: number) => {
			const file = await tg.build(create, count);
			for (let index = 0; index < count; index++) {
				await tg.build(echo, file, index).cached(false);
			}
			return true;
		};
	'
}

# Build with each number of children and return the number of permissions that the remote examined.
def measure [url: string, token: string, local: record, path: path, count: int] {
	let watch = checkpoint watch verification.cache.entry --count --token $token --url $url
	let output = timeout 30s tg --url $local.url build --remote $path -A ($count | into string) | complete
	success $output
	assert equal ($output.stdout | from json) true
	let hits = checkpoint count $watch
	checkpoint unwatch $watch
	$hits
}

# Run the builds with only the near cache, and with a shared cache too.
let shared = { cache: { kind: lmdb }, verification: { permissions: { cache: { enabled: true } } } }
for case in [[name config]; [near {}] [shared $shared]] {
	let token = random chars
	let config = {
		authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
		checkpoints: true
		roles: [api indexer scheduler]
	}
	let remote = server spawn --name $'($case.name)_remote' --config ($config | merge $case.config)
	let created = tg --url $remote.url --token $token runner create | from json
	server spawn --name $'($case.name)_runner' --config {
		remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } }
		roles: [api indexer runner]
		runner: { id: $created.data.id, remote: default, token: $created.token.string }
	} | ignore
	let alice = tg --url $remote.url login --raw --name alice | from json
	let local = server spawn --name $'($case.name)_local' --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
	}

	let small = measure $remote.url $token $local $path 8
	let large = measure $remote.url $token $local $path 32
	assert ($small > 0)
	assert ($large <= 5 * $small) $'quadrupling the children increased the permissions examined from ($small) to ($large) with the ($case.name) cache'
}
