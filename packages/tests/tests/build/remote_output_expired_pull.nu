use ../../util/test.nu *

# Pass the cached wrapper output to a new process as an input.

let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export const source = () => tg.directory({ directory: tg.directory({ file: tg.file("hello") }) });

		export const wrapper = () => tg.build(source);

		export const read = async (directory: tg.Directory) => {
			const file = await directory.get("directory/file").then(tg.File.expect);
			return await file.text;
		};

		export default async function () {
			const directory = await tg.build(wrapper).cached(true);
			return tg.build(read, directory);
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

advance_time $remote 2hr
let output = tg --url $local.url build $path | from json
assert equal $output 'hello'
