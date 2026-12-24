use ../../util/test.nu *

# A local directory wraps the output of a remote cache hit. The remote has never seen the wrapper.
let remote = server spawn --name remote
let local = server spawn --name local --config { remotes: { entries: { default: { url: $remote.url } } } }
let path = artifact {
	tangram.ts: '
		export function jq() { return tg.directory({ bin: tg.directory({ jq: tg.file("jq") }) }); }
		export default async function () {
			return tg.directory({ local: await tg.build(jq) });
		}
	',
}
tg --url $remote.url build $"($path)#jq" | ignore
tg --url $remote.url index
let parent = tg --url $local.url build --detach $path
let wrapper = tg --url $local.url wait $parent | from json | get output.value
let child = tg --url $local.url process children $parent | from json | first
assert $child.cached "jq should be a remote cache hit"
let destination = mktemp -d | path join env
tg --url $local.url checkout --path $destination $wrapper
assert equal (open --raw ($destination | path join local bin jq)) 'jq'
