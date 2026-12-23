use ../../util/test.nu *
use ../../util/checkin.nu checkin-output

# A graph pointer resolves to the stored artifact at the requested path.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
	remotes: {}
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let module = artifact {
	tangram.ts: '
		export default async () => {
			const graph = await tg.graph({ nodes: [
				{ kind: "directory", entries: { program: 1 } },
				{ kind: "file", contents: "contents", dependencies: { self: 1 } },
			] });
			return tg.directory({ graph, index: 0, kind: "directory" });
		};
	'
}
let directory = tg --token $alice.token build $module | str trim
let directory_id = $directory | split row "?" | first
tg --token $alice.token index
let root = tg --token $alice.token checkout $directory | str trim
let path = $root | path join program
let output = checkin-output $local $path --token $alice.token
assert equal $output.source { kind: store, id: $directory_id, path: program }
failure (tg --token $bob.token read $output.artifact | complete)
let contents = tg --token $alice.token read $output.artifact
assert equal $contents contents
