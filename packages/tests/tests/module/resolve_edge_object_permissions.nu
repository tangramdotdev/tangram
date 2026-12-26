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
			const c = await tg.file({ contents: "export default 3;", module: "typescript" });
			const bModule = await tg.file({
				contents: `import "./c"; export default 2;`,
				dependencies: { "./c": c },
				module: "typescript",
			});
			const bChildDirectory = await tg.directory({ "tangram.ts": bModule });
			const bDirectory = await tg.directory({
				children: [{ directory: bChildDirectory, count: 1, last: "tangram.ts" }],
			});
			const a = await tg.file({
				contents: `import "./b"; export default 1;`,
				dependencies: { "./b": bDirectory },
				module: "typescript",
			});
			const module = new tg.Module({
				kind: "typescript",
				referent: { node: a, options: {} },
			});
			const command = await tg.command({
				args: [tg.Command.Value.value(module)],
				executable: "tg",
				host: tg.host.current,
			});
			await command.store();
			return {
				a: a.id,
				b: bModule.id,
				bChildDirectory: bChildDirectory.id,
				bDirectory: bDirectory.id,
				c: c.id,
				module: tg.Module.toData(module),
			};
		}
	'
}

let case = tg --token $alice.token build $path | from json
tg --token $alice.token index
assert equal $case.module.referent $case.a

let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand

# Grant access to the root only.
failure (tg --token $bob.token get $case.b | complete) 'bob must not read the object by its ID alone'
tg --token $alice.token grant $bob.user.id object_subtree $case.a
tg --token $alice.token index --database
let b = resolve-module $socket $bob.token $case.module './b'
success (tg --token $bob.token get $case.b | complete)

let c = resolve-module $socket $bob.token $b.module $'./c?ancestors[0]=($case.a)'
success (tg --token $bob.token get $case.c | complete)
