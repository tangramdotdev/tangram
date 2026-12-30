use ../../util/test.nu *

# Bare process IDs remain usable for local, cached, and remote processes.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}
let path = artifact { tangram.ts: 'export default () => "hello";' }

for location in [--local --remote] {
	for operation in [spawn build run] {
		let detach = if $operation == spawn { [] } else { [--detach] }
		let id = tg $operation $location --sandbox --stdin=null --stdout=log --stderr=log ...$detach $path
		assert equal $id ($id | referent node)
		tg wait $id | ignore
	}

	for operation in [build run] {
		let output = tg --verbose $operation $location --sandbox --stdin=null --stdout=log --stderr=log $path | complete
		success $output
		let id = $output.stderr | parse --regex 'info spawned (?:✦ )?(?<id>pcs_\S+)' | get 0.id
		assert equal $id ($id | referent node)
		tg wait $id | ignore
	}
}
