use ../../util/test.nu *

# Run the wrapper again with the remote process cached locally.

let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export const source = () => tg.directory({ directory: tg.directory({ file: tg.file("hello") }) });

		export const wrapper = () => tg.build(source);

		export default async function () {
			const directory = await tg.build(wrapper).cached(false);
			const file = await directory.get("directory/file").then(tg.File.expect);
			return await file.text;
		}
	',
}

# Populate the remote cache.
let source = tg --url $remote.url --token $alice.token build --detach $'($path)#source' | referent node
tg --url $remote.url --token $alice.token wait $source | ignore
tg --url $remote.url --token $root_token index

let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Cache the local wrapper without reading the file.
let wrapper = tg --url $local.url build --detach $'($path)#wrapper' | referent node
tg --url $local.url wait $wrapper | ignore
tg --url $local.url index --capture
let children = tg --url $local.url process children $wrapper | from json
assert equal $children.0.id $source "the wrapper should reuse the remote process."

# Cache the remote process without fetching its output.
tg --url $local.url process get $source | ignore
tg --url $local.url index

advance_time $remote 2hr
let output = tg --url $local.url build $path | from json
assert equal $output 'hello'
