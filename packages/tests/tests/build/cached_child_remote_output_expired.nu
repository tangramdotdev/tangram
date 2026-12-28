use ../../util/test.nu *

# The output of a remote cache hit remains readable through a cached local process after the permission that the remote cached for the cache hit expires.

let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export const source = () => tg.directory({ directory: tg.directory({ file: tg.file("hello") }) });

		export const direct = () => tg.build(source);

		export const descendant = async () => (await tg.build(source)).get("directory");

		export const read = async (directory: tg.Directory, path: string) => {
			const file = await directory.get(path).then(tg.File.expect);
			return await file.text;
		};

		export const readDescendant = async () => read(await tg.build(descendant).cached(true), "file");

		export const readStored = async () => read(await tg.build(direct).cached(false), "directory/file");

		export const pull = async () => tg.build(read, await tg.build(direct).cached(true), "directory/file");
	',
}

# Populate the remote cache.
let source = tg --url $remote.url --token $alice.token build --detach $'($path)#source' | referent node
tg --url $remote.url --token $alice.token wait $source | ignore
tg --url $remote.url --token $root_token index

# Return the remote output from a local process that does not read it, on a server for each test, because a read stores the output.
let tests = [
	{ child: descendant, parent: readDescendant }
	{ child: direct, parent: readStored }
	{ child: direct, parent: pull }
]
let tests = $tests | each {|test|
	let local = server spawn --name $test.parent --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
	}
	let child = tg --url $local.url build --detach $'($path)#($test.child)' | referent node
	tg --url $local.url wait $child | ignore
	tg --url $local.url index --capture
	let children = tg --url $local.url process children $child | from json
	assert equal $children.0.id $source "the child should reuse the remote process."

	# Store the remote process without its output, so that the next spawn is a local cache hit.
	if $test.parent == readStored {
		tg --url $local.url process get $source | ignore
		tg --url $local.url index
	}
	$test | insert local $local
}

# Expire the permission before each test, because the previous test renews it.
for test in $tests {
	advance_time $remote 2hr
	let output = tg --url $test.local.url build $'($path)#($test.parent)' | complete
	success $output $'the ($test.parent) test should read the output.'
	assert equal ($output.stdout | from json) 'hello'
}
