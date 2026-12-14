use ../../util/test.nu *

# Checking and formatting a package leave its exports for explicit invocation.

let local = server spawn
let path = artifact {
	tangram.ts: '
		export const check = () => { throw new Error("the check export ran"); };
		export const format = () => { throw new Error("the format export ran"); };
	'
}
cd $path
success (tg check | complete)
success (tg format | complete)

let output = tg .#check | complete
failure $output
assert ($output.stderr | str contains 'the check export ran') $output.stderr

let output = tg .#format | complete
failure $output
assert ($output.stderr | str contains 'the format export ran') $output.stderr
