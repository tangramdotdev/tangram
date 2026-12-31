use ../../util/test.nu *

# A command argument appears in the process tree with its expected value.

let local = server spawn

let root = artifact {
	tangram.ts: r#'
		import { run } from "./a.tg.ts";
		export function target() { return "hello"; }
		export default async function () {
			return await tg.build(run, target);
		}
	'#
	"a.tg.ts": r#'
		export async function run(f) {
			return await tg.build(f);
		}
	'#
}

let process = tg build --detach --raw $root | from json | get process
let output = tg wait $process
snapshot $output '{"exit":0,"output":"hello"}'
let tree = tg view --pretty --tree=graph --mode=inline --expand-processes $process | ansi strip | str replace --all --regex 'host: "[^"]+"' 'host: "<host>"'

snapshot --normalize-ids $tree '
	⚙︎ ✓ pcs_0000000000000000000000000000
	├╴S output: "hello"
	├╴∷ command: map
	│ ├╴≡ args: array
	│ │ ├╴∷ map
	│ │ │ ├╴S kind: "string"
	│ │ │ └╴S value: "builtin"
	│ │ ├╴∷ map
	│ │ │ ├╴S kind: "string"
	│ │ │ └╴S value: "javascript"
	│ │ ├╴∷ map
	│ │ │ ├╴S kind: "string"
	│ │ │ └╴S value: "--export"
	│ │ ├╴∷ map
	│ │ │ ├╴S kind: "string"
	│ │ │ └╴S value: "default"
	│ │ └╴∷ map
	│ │   ├╴S kind: "value"
	│ │   └╴∷ value: map
	│ │     ├╴S kind: "module"
	│ │     └╴∷ value: map
	│ │       ├╴S kind: "typescript"
	│ │       └╴S referent: "fil_010000000000000000000000000000000000000000000000000000"
	│ ├╴∷ executable: map
	│ │ └╴S path: "tg"
	│ └╴S host: "<host>"
	└╴⋮ children
	  └╴⚙︎ ✓ pcs_0011111111111111111111111111
	    ├╴S output: "hello"
	    ├╴∷ command: map
	    │ ├╴≡ args: array
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "string"
	    │ │ │ └╴S value: "builtin"
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "string"
	    │ │ │ └╴S value: "javascript"
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "string"
	    │ │ │ └╴S value: "--export"
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "string"
	    │ │ │ └╴S value: "run"
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "value"
	    │ │ │ └╴∷ value: map
	    │ │ │   ├╴S kind: "module"
	    │ │ │   └╴∷ value: map
	    │ │ │     ├╴S kind: "typescript"
	    │ │ │     └╴S referent: "fil_011111111111111111111111111111111111111111111111111111"
	    │ │ ├╴∷ map
	    │ │ │ ├╴S kind: "string"
	    │ │ │ └╴S value: "-A"
	    │ │ └╴∷ map
	    │ │   ├╴S kind: "value"
	    │ │   └╴∷ value: map
	    │ │     ├╴S kind: "object"
	    │ │     └╴S value: "cmd_010000000000000000000000000000000000000000000000000000"
	    │ ├╴∷ executable: map
	    │ │ └╴S path: "tg"
	    │ └╴S host: "<host>"
	    └╴⋮ children
	      └╴⚙︎ ✓ pcs_0022222222222222222222222222
	        ├╴S output: "hello"
	        └╴∷ command: map
	          ├╴≡ args: array
	          │ ├╴∷ map
	          │ │ ├╴S kind: "string"
	          │ │ └╴S value: "builtin"
	          │ ├╴∷ map
	          │ │ ├╴S kind: "string"
	          │ │ └╴S value: "javascript"
	          │ ├╴∷ map
	          │ │ ├╴S kind: "string"
	          │ │ └╴S value: "--export"
	          │ ├╴∷ map
	          │ │ ├╴S kind: "string"
	          │ │ └╴S value: "target"
	          │ └╴∷ map
	          │   ├╴S kind: "value"
	          │   └╴∷ value: map
	          │     ├╴S kind: "module"
	          │     └╴∷ value: map
	          │       ├╴S kind: "typescript"
	          │       └╴S referent: "fil_010000000000000000000000000000000000000000000000000000"
	          ├╴∷ executable: map
	          │ └╴S path: "tg"
	          └╴S host: "<host>"
'
