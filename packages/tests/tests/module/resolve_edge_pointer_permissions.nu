use ../../util/test.nu *
use ../../util/module.nu *

# A reader can resolve imports through successive dependencies.

let local = server spawn --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { users: { providers: { insecure: true } } }
}

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

let path = artifact {
	tangram.ts: '
		export default async function () {
			const dependencyGraph = await tg.graph({
				nodes: [
					{ kind: "directory", entries: { "tangram.ts": 1 } },
					{ kind: "file", contents: `import "./c"; export default 2;`, dependencies: { "./c": 2 }, module: "typescript" },
					{ kind: "file", contents: "export default 3;", module: "typescript" },
				],
			});
			const graph = await tg.graph({
				nodes: [
					{
						kind: "file",
						contents: `import "./b"; export default 1;`,
						dependencies: { "./b": { graph: dependencyGraph, index: 0, kind: "directory" } },
						module: "typescript",
					},
				],
			});
			const pointer: tg.Graph.Pointer = { graph, index: 0, kind: "file" };
			const module = new tg.Module({
				kind: "typescript",
				referent: { node: pointer, options: {} },
			});
			const command = await tg.command({
				args: [tg.Command.Value.value(module)],
				executable: "tg",
				host: tg.host.current,
			});
			await command.store();
			return {
				dependencyGraph: dependencyGraph.id,
				graph: graph.id,
				module: tg.Module.toData(module),
			};
		}
	'
}

let case = tg --token $alice.token build $path | from json
tg --token $alice.token index
assert equal $case.module.referent $'graph=($case.graph)&index=0&kind=file'

let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand

# Grant access to the root only.
failure (tg --token $bob.token get $case.dependencyGraph | complete) 'bob must not read the object by its ID alone'
tg --token $alice.token grant $bob.user.id object_subtree $case.graph
tg --token $alice.token index --database
let b = resolve-module $socket $bob.token $case.module './b'
success (tg --token $bob.token get $case.dependencyGraph | complete)

let c = resolve-module $socket $bob.token $b.module './c'
success (tg --token $bob.token get $case.dependencyGraph | complete)
