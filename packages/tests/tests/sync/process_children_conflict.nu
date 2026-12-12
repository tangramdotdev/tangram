use ../../util/test.nu *

# A lazy pull must use the first child list stored for a process, even when the list arrives while the pull is in flight.
let remote = server spawn --name remote --config { advanced: { checkpoints: true } }
let parent = "pcs_00081061050r3gg28a1c60t3gf20"
let child = "pcs_00041061050r3gg28a1c60t3gf20"
let data = {
	children: [],
	command: "cmd_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0",
	created_at: 0,
	exit: 0,
	finished_at: 1,
	host: "x86_64-linux",
	status: "finished",
}
let parent_data = $data | update children [{ process: $child }]
tg --url $remote.url process put $child ($data | to json)
tg --url $remote.url process put $parent ($parent_data | to json)
tg --url $remote.url index

for conflict in [true false] {
	let local = server spawn --name $'local-($conflict)' --config {
		remotes: { default: { url: $remote.url } },
	}

	# Hold the response until the local server stores the parent with or without its own list.
	let watch = (
		tg --url $remote.url checkpoint watch sync.put.store.process --params ({ id: $parent } | to json)
		| from json
		| get watch
	)
	let pull = job spawn {
		let job_id = job id
		let output = tg --url $local.url pull --lazy --process-children $parent | complete
		$output | job send --tag $job_id 0
	}
	tg --url $remote.url checkpoint wait --timeout 10s sync.put.store.process $watch | ignore
	let local_data = if $conflict { $data } else { $data | reject children }
	tg --url $local.url process put $parent ($local_data | to json)
	tg --url $remote.url checkpoint unwatch sync.put.store.process $watch

	# A conflict must fail before fetching the child, while a missing list can be completed.
	let output = job recv --tag $pull --timeout 10sec
	if $conflict {
		failure $output
		assert ($output.stderr | str contains "cannot replace the existing process children") $output.stderr
		assert equal (tg --url $local.url process children --local $parent | from json) []
		failure (tg --url $local.url process get --local $child | complete)
	} else {
		success $output
		let children = tg --url $local.url process children --local $parent | from json
		assert equal ($children.0.process | split row '?' | first) $child
		success (tg --url $local.url process get --local $child | complete)
	}
}
