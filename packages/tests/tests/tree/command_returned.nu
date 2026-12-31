use ../../util/test.nu *

# The view command renders the expected process tree for a process that builds a command which itself builds another command.

let local = server spawn
let path = artifact {
	a.tg.ts: 'export default function () { return 42; }',
	b.tg.ts: '
		import a from "./a.tg.ts";
		export default function () { return tg.command(a); }
	',
	c: {
		tangram.ts: '
			import b from "../b.tg.ts";
			export default async function () {
				let command = await tg.build(b);
				return tg.build(command);
			}
		'
	}
}

let id = tg build -d ($path | path join 'c') | referent node
let output = tg wait $id
snapshot $output '{"exit":0,"output":42.0}'
assert equal (tg output -D 1 $id) (tg output --depth 1 $id)

let output = tg view --pretty --tree=graph $id --mode=inline --expand-processes -D 1

let tree = tg tree --pretty --tree=graph --depth 1 $id
assert equal $tree $output

snapshot --normalize-ids $output '
	⚙︎ ✓ pcs_0000000000000000000000000000
	├╴N output: 42
	├╴∷ command: map
	└╴⋮ children
	  ├╴⚙︎ ✓ pcs_0011111111111111111111111111
	  └╴⚙︎ ✓ pcs_0022222222222222222222222222
'
