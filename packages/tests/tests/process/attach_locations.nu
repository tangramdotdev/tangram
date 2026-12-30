use ../../util/test.nu *

# A remote connection can select another region, and an existing process can be discovered there.
const proxy_path = path self ../../util/process_attach_proxy.js
let port = port
let log = mktemp
let ready = mktemp -d | path join ready
^mkfifo $ready
let instance = instance --cloud --primary-region west --regions [
	{ name: west }
	{ name: east, url: $'http://127.0.0.1:($port)' }
] --config {
	cache: { kind: lmdb, map_size: 10_485_760 },
	checkout: { enabled: true },
	index: { kind: lmdb, map_size: 10_485_760 },
	multi_server: false,
	roles: [api indexer scheduler runner],
}
let remote_east = server spawn --instance $instance --region east --name remote-east
let socket = $remote_east.directory | path join socket
let proxy = job spawn { node $proxy_path $socket $port $log $ready }
success (timeout 30s cat $ready | complete) "the proxy should listen"
let remote_west = server spawn --instance $instance --region west --name remote-west --url (instance region url $instance west)
let local_missing = server spawn --name local-missing
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote_west.url }, missing: { url: $local_missing.url } } }
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			let location = { components: [{ name: "default", regions: ["east"] }] };
			let spawned = await tg.spawn`read line; echo "$line"`
				.stdin("pipe")
				.stdout("pipe")
				.stderr("null")
				.sandbox()
				.location(location)
				.connection("run");
			tg.assert(JSON.stringify(spawned.location) === JSON.stringify(location));
			await spawned.detach();
			tg.assert(typeof spawned.id === "string");
			for (let location of [
				undefined,
				{
					components: [
						{ name: "missing" },
						{ name: "default", regions: ["west", "east"] },
					],
				},
			]) {
				let attached = await tg.Process.attach(spawned.id, {
					lease: spawned.lease,
					location,
				});
				tg.assert(
					JSON.stringify(attached.location) === JSON.stringify(spawned.location),
				);
				await attached.detach();
			}
			let attached = await tg.Process.attach(spawned.id, {
				lease: spawned.lease,
				location: spawned.location,
			});
			let [, text, outcome] = await Promise.all([
				attached.stdin.writeAll(tg.encoding.utf8.encode("attached\n")),
				attached.stdout.text(),
				attached.wait(),
			]);
			tg.assert(text === "attached\n");
			tg.assert(outcome.exit === 0);
			return "ok";
		}
	'
}
let output = tg --url $local.url run $path | from json
assert equal $output "ok"
job kill $proxy
