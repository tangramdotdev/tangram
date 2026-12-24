use ../../util/test.nu *

# A local cache hit can refer to an output that is only available on the remote.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
let path = artifact {
	tangram.ts: '
		export function child() {
			return tg.file("hello");
		}

		export default async function () {
			const file = tg.File.expect(await tg.build(child).cached(true));
			return await file.text;
		}
	'
}

# Pull the process without its output, then read the output from the parent.
let child = tg --url $remote.url build --detach $'($path)#child' | referent node
tg --url $remote.url wait $child | ignore
tg --url $remote.url index
tg --url $local.url pull --no-process-output-objects $child | ignore
tg --url $local.url index
let file = tg --url $local.url process output --json --local $child | from json | get value
assert not ($file | str contains 'location=local') "the output should not inherit the process's local location"
let output = tg --url $local.url build $path
snapshot $output '"hello"'
