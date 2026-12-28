use test.nu *

# Read a remote output after the cached permission expires.
export def --env read-remote-output [reader: string, --wrapper: string, --store] {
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

			export const readSource = async () => read(await tg.build(source).cached(true), "directory/file");

			export const readDirect = async () => read(await tg.build(direct).cached(true), "directory/file");

			export const readDescendant = async () => read(await tg.build(descendant).cached(true), "file");

			export const readStored = async () => read(await tg.build(direct).cached(false), "directory/file");

			export const pull = async () => tg.build(read, await tg.build(direct).cached(true), "directory/file");
		',
	}

	# Populate the remote cache.
	let source = tg --url $remote.url --token $alice.token build --detach $'($path)#source' | referent node
	tg --url $remote.url --token $alice.token wait $source | ignore
	tg --url $remote.url --token $root_token index

	let local = server spawn --name local --config {
		remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
	}

	if $wrapper != null {
		# Cache the local wrapper without reading the file.
		let child = tg --url $local.url build --detach $'($path)#($wrapper)' | referent node
		tg --url $local.url wait $child | ignore
		tg --url $local.url index --capture
		let children = tg --url $local.url process children $child | from json
		assert equal $children.0.id $source "the wrapper should reuse the remote process."
	}

	if $store {
		# Cache the remote process without fetching its output.
		tg --url $local.url process get $source | ignore
		tg --url $local.url index
	}

	advance_time $remote 2hr
	let output = tg --url $local.url build $'($path)#($reader)' | from json
	assert equal $output 'hello'
}
