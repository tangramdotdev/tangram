use ../util/test.nu *

# The children of a build process report their names and cached status, and named child processes can be built individually.

let local = server spawn
let path = artifact {
	tangram.ts: r#'
		export function foo() { return "foo"; }
		export function bar() { return "bar"; }
		export default async function () {
			return [
				await tg.build(foo).named("foo"),
				await tg.build(bar).named("bar")
			]
		}
	'#
}
let output = tg build $"($path)#foo" | complete
success $output
snapshot $output.stdout '
	"foo"

'

tg index

let process = tg build --detach --raw $path | from json
let output = tg wait $process.process
snapshot $output '{"exit":0,"output":["foo","bar"]}'

let children = tg process children --all-columns $process.process | from json

let foo = $children | get 0 | reject -o location | to json
snapshot --normalize-ids $foo '
	{
	  "id": "pcs_0000000000000000000000000000",
	  "cached": true,
	  "name": {
	    "custom": "foo"
	  }
	}
'

let bar = $children | get 1 | reject -o location | to json
snapshot --normalize-ids $bar '
	{
	  "id": "pcs_0000000000000000000000000000",
	  "name": {
	    "custom": "bar"
	  }
	}
'
