use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# A loaded module must retain the permissions needed to push a child command.
let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
	verification: { permissions: { initial: false, final: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	verification: { permissions: { initial: false, final: false } },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Reproduce a child command containing a module artifact.
let path = artifact {
	tangram.ts: 'export default async () => await tg.build(child); export function child() { return 1; }',
}
let output = timeout 20s tg --url $local.url build --remote $path | complete
success $output 'the parent should be able to wait for its child'
assert equal $output.stdout "1\n"

# A cycle makes the modules use graph pointers and exercises static and repeated dynamic imports.
let path = artifact {
	tangram.ts: '
		import { child } from "./child.tg.ts";
		export const value = 1;
		export default async () => {
			await import("./child.tg.ts");
			return await tg.build(child);
		};
	',
	child.tg.ts: '
		import { value } from "./tangram.ts";
		export function child() { return value; }
	',
}
let output = timeout 20s tg --url $local.url build --remote $path | complete
success $output 'the graph module should retain its permissions after another import'
assert equal $output.stdout "1\n"
