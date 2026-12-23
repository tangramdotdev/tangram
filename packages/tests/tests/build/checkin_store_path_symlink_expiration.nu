use ../../util/test.nu *

# Symlink targets remain accessible after the original object permissions expire.

for case in [
	{ time: '2026-01-01T00:01:01Z', reuse: false },
	{ time: '2026-01-01T00:01:21Z', reuse: true },
	# The process starts at 40s, so permissions cached during checkout expire at 100s.
	{ time: '2026-01-01T00:01:41Z', reuse: false },
] {
	let root_token = random chars
	let server = server spawn --now '2026-01-01T00:00:00Z' --config {
		advanced: { checkpoints: true }
		authentication: { root: { token: $root_token } }
		verification: { permissions: { cache: { ttl: 60 } } }
		object: { permission_ttl: 60 }
		scheduler: { runner_ttl: 300 }
		vfs: false
	}
	let path = artifact {
		tangram.ts: '
			export default async function () {
				const graph = await tg.graph({ nodes: [
					{ kind: "symlink", artifact: 1 },
					{ kind: "symlink", artifact: 2 },
					{ kind: "directory", entries: {} },
				] });
				const directory = await tg.directory({ graph, index: 2, kind: "directory" });
				return tg.command({
					args: ["-ec", `
						id=$(tg checkin "\${INPUT%/*}/${directory.id}")
						tg object get "$id"
					`],
					env: { INPUT: tg.symlink({ graph, index: 0, kind: "symlink" }) },
					executable: "/bin/sh",
					host: tg.host.current,
				});
			}
		'
	}
	let command = tg --token $root_token build $path | str trim | split row '?' | first
	let sandbox = tg --token $root_token sandbox create --no-network | referent node

	# Reuse a previously materialized target.
	if $case.reuse {
		advance_time $server 20sec
		let output = tg --token $root_token run $'--sandbox=($sandbox)' $command | complete
		success $output
	}

	set_time $server '2026-01-01T00:00:40Z'
	let watch = tg --token $root_token checkpoint watch runner.process.start | from json | get watch
	let process = tg --token $root_token run $'--sandbox=($sandbox)' --detach $command | referent node
	let output = tg --token $root_token checkpoint wait --timeout 30s runner.process.start $watch | complete
	success $output "the process must reach the start checkpoint"
	# Index the process before cache expiry.
	let output = timeout 30s tg --token $root_token index | complete
	success $output
	set_time $server $case.time
	tg --token $root_token checkpoint continue runner.process.start $watch 0
	tg --token $root_token checkpoint unwatch runner.process.start $watch
	let output = timeout 30s tg --token $root_token wait $process | from json
	assert equal $output.exit 0 $case.time
	tg --token $root_token sandbox destroy $sandbox
	server stop $server
}
