use ../../util/test.nu *

# A completion notification restarts the first status/wait observation.
let local_owner = server spawn --name local-owner --config {
	advanced: { checkpoints: true },
	control: { read_timeout: 60 },
	process: { status_wakeup_interval: 3600 },
	roles: [api indexer scheduler],
}
let created = tg --url $local_owner.url runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { trusted: true, url: $local_owner.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.token },
}
for method in [status wait] {
	let finish = tg --url $runner.url checkpoint watch runner.process.finish | from json | get watch
	let source = ['export default () => ' ($method | to json) ';'] | str join
	let path = artifact { tangram.ts: $source }
	let process = tg --url $local_owner.url spawn --no-tokens $path | referent node
	tg --url $runner.url checkpoint wait --timeout 10s runner.process.finish $finish | ignore
	tg --url $local_owner.url index
	let watch = tg --url $local_owner.url checkpoint watch process.get.control | from json | get watch
	let reader = job spawn {
		let job_id = job id
		let output = if $method == status { timeout 10s tg --url $local_owner.url process status --no-timeout $process | complete } else { timeout 10s tg --url $local_owner.url wait $process | complete }
		$output | job send --tag $job_id 0
	}
	tg --url $local_owner.url checkpoint wait --timeout 10s process.get.control $watch | ignore
	tg --url $runner.url checkpoint unwatch runner.process.finish $finish
	let output = job recv --tag $reader --timeout 15sec
	success $output
	if $method == status {
		assert ($output.stdout | str contains 'finished')
	} else {
		let output = $output.stdout | from json
		assert equal $output.exit 0
		assert equal $output.output $method
	}
	tg --url $local_owner.url checkpoint unwatch process.get.control $watch
}
