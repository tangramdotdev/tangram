use ../../util/test.nu *

# Both clients pass the checked-in referents directly to checkout and return paths in input order.
let local = server spawn
let modules = artifact {
	'client.tg.ts': '
		export default async function (source: string, path: string) {
			const options = { root: true, lock: null, watch: false };
			const first = await tg.checkin({ path: source + "/first", options, updates: [] });
			const second = await tg.checkin({ path: source + "/second", options, updates: [] });
			const paths = await tg.checkout({ nodes: [second.artifact, first.artifact] });
			const copy = await tg.checkout({ nodes: [first.artifact], path, lock: null });
			return { paths, copy };
		}
	'
	'client.tg.py': '
		async def default(source: str, path: str):
			options: tg.Checkin.Options = {"root": True, "lock": None, "watch": False}
			first = await tg.checkin({"path": source + "/first", "options": options, "updates": []})
			second = await tg.checkin({"path": source + "/second", "options": options, "updates": []})
			paths = await tg.checkout({"nodes": [second["artifact"], first["artifact"]]})
			copy = await tg.checkout({"nodes": [first["artifact"]], "path": path, "lock": None})
			return {"paths": paths, "copy": copy}
	'
}
let source = artifact { first: { 'config.toml': 'one' }, second: 'two' }
for name in [client.tg.ts client.tg.py] {
	let module = $modules | path join $name
	success (tg check $module | complete)
	let path = mktemp --directory | path join 'a copy'
	let output = tg run --no-sandbox --json $module -- $source $path | from json | get value
	assert equal ($output.paths | length) 2
	assert equal (open --raw $output.paths.0) 'two'
	assert equal (open --raw ($output.paths.1 | path join config.toml)) 'one'
	assert equal $output.copy [$path]
	let config = $path | path join config.toml
	assert equal (open --raw $config) 'one'

	# A second checkout without force must leave edits in place.
	'edited' | save --force $config
	failure (tg run --no-sandbox $module -- $source $path | complete)
	assert equal (open --raw $config) 'edited'
}
