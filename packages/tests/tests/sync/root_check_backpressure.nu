use ../../util/test.nu *

# A runner must be able to sync many command inputs even when the remote can queue only one index read.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	index: { kind: lmdb, read_channel_capacity: 1 },
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { capacity: { cpus: 2 }, id: $created.data.id, remote: 'default', token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			const inputs = await Promise.all(
				Array.from({ length: 32 }, (_, i) => tg.directory({ input: tg.file(String(i)) })),
			);
			return Promise.all(
				Array.from({ length: 32 }, (_, i) => tg.build(child, inputs, String(i))),
			);
		}

		export function child(inputs: tg.Directory[], index: string) {
			return inputs.length + Number(index);
		}
	',
}

let output = tg --url $local.url build --remote $path | complete
success $output 'all children must finish despite backpressure on index reads'
assert equal ($output.stdout | from json) (32..63 | collect)
