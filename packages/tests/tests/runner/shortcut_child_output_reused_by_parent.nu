use ../../util/test.nu *

# A shortcut parent wrapping a shortcut child's nested directory output reuses the child's pushed objects on the single runner sync without blocking or losing authorization for the caller.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { cpus: 3, id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			let child_dir = await tg.build(child).sandbox();
			return await tg.directory({
				child: child_dir,
				extra: tg.file("from-parent"),
			});
		}

		export async function child() {
			return await tg.directory({
				"a.txt": tg.file("hello-from-child"),
				nested: tg.directory({
					"b.txt": tg.file("nested-child-file"),
				}),
			});
		}
	',
}

# Build remotely as alice so the parent and shortcut child run on the same runner.
let output = tg --url $local.url build --remote --cached=false $path | str trim
let dir = $output | referent node
assert ($dir | str starts-with 'dir_')

# Check out the wrapped directory through the local server from the remote as alice and verify all files.
let dest = mktemp -d
let checkout = tg --url $local.url checkout --force --path $dest $output | complete
success $checkout 'alice should check out the wrapped directory from the remote'
assert equal (open --raw ($dest | path join extra) | str trim) 'from-parent'
assert equal (open --raw ($dest | path join child a.txt) | str trim) 'hello-from-child'
assert equal (open --raw ($dest | path join child nested b.txt) | str trim) 'nested-child-file'

# Verify the directory object itself is accessible from the remote after indexing.
success (tg --url $remote.url --token $root_token index | complete) 'the remote should finish indexing'
let got = tg --url $local.url object get --remote --bytes $output | complete
success $got 'alice should be able to get the wrapped directory after indexing'
