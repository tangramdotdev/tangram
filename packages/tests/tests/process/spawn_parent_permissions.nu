use ../../util/test.nu *

# CLI process references remain usable for local, cached, and remote processes.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { default: { url: $remote.url } },
}
let path = artifact { tangram.ts: 'export default () => "hello";' }

for location in [--local --remote] {
	for operation in [spawn build run] {
		let detach = if $operation == spawn { [] } else { [--detach] }
		let referent = tg $operation $location --sandbox --stdin=null --stdout=log --stderr=log ...$detach $path | str trim
		tg wait $referent | ignore
	}

	for operation in [build run] {
		let output = tg --quiet=false $operation $location --sandbox --stdin=null --stdout=log --stderr=log $path | complete
		success $output
		let referent = $output.stderr | lines | where { str starts-with 'info pcs_' } | first | split row ' ' | get 1
		tg wait $referent | ignore
	}
}
