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

# A Python child command must keep the loaded module's permissions.
let path = artifact {
    'tangram.py': '
        def child():
            return 1
        async def default():
            return await tg.build(child)
    '
}
let output = timeout 20s tg --url $local.url build --remote $path | complete
success $output 'the python parent should be able to wait for its child'
assert equal $output.stdout "1\n"

# Reimporting a graph module must retain the permissions returned by its first load.
let path = artifact {
    'tangram.py': '
        value = 1
        from .child import child as child_command
        async def default():
            from .child import child as again
            assert again is child_command
            return await tg.build(again)
    '
    'child.tg.py': '
        from . import value
        def child():
            return value
    '
}
let output = timeout 20s tg --url $local.url build --remote $path | complete
success $output 'the python graph module should retain its permissions after another import'
assert equal $output.stdout "1\n"
