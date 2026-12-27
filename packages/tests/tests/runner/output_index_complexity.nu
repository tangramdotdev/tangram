use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

# The work to record a finished process's permissions on the objects that it gave to other processes must be linear in the number of the objects, even if there are exponentially many paths to them.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	# Store objects independently so that holding the padding does not hold the other objects.
	sync: { get: { store: { lmdb: { object_concurrency: 4, object_max_batch: 1 } } } },
	verification: { permissions: { searches: false } },
	vfs: true,
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Each directory names the two directories below it, so that the output gains one directory for each level.
def package [padding: string] {
	artifact {
		tangram.ts: '
			import source from "./source" with { type: "directory" };
			export default async (depth: number) => {
				let a = await tg.directory({ file: `${depth}`, source });
				let b = await tg.directory({ z: a });
				for (let i = 0; i < depth; i++) {
					const c = await tg.directory({ p: b, q: a });
					a = b;
					b = c;
				}
				return b;
			};
		',
		source: { pad: $padding },
	}
}

# Hold the background capture of permissions, so that only the eviction can record them, and count the objects that it verifies.
let capture = checkpoint watch capture.started --url $remote.url --token $root_token
def verified [depth: int] {
	# Hold the store of the padding until the process exits, so that the subtrees of its output are not proven when it finishes.
	let padding = $'padding ($depth)'
	let path = package $padding
	let pad = tg --url $local.url put ('tg.blob("' + $padding + '")') | referent node
	let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $pad }
	let count = checkpoint watch permission.evict.prove --count --url $remote.url --token $root_token
	let start = checkpoint watch runner.process.start --url $remote.url --token $root_token
	let build = job spawn {
		let job_id = job id
		let output = timeout 40s tg --url $local.url build --remote $path --arg-value $depth | complete
		$output | job send --tag $job_id 0
	}
	let process = checkpoint wait $start
	let evicted = checkpoint watch permission.evict.finished --url $remote.url --token $root_token --params { principal: $process.params.process }
	let exit = checkpoint watch runner.process.exit --url $remote.url --token $root_token
	checkpoint unwatch $start
	checkpoint wait $exit | ignore
	checkpoint unwatch $exit
	checkpoint unwatch $store
	checkpoint wait $evicted | ignore
	checkpoint unwatch $evicted
	success (job recv --tag $build --timeout 50sec) 'the build should finish'
	let output = checkpoint count $count
	checkpoint unwatch $count
	$output
}
let shallow = verified 12
let deep = verified 24
checkpoint unwatch $capture
print $"shallow: ($shallow), deep: ($deep)"

assert ($shallow > 12) 'the eviction should verify every directory'
assert ($deep <= ($shallow * 2)) $'the eviction verified ($deep) objects for the deep output and ($shallow) for the shallow output'
