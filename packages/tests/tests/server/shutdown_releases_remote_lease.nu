use ../../util/test.nu *

# Closing an intermediary's attach stream releases its lease at the remote.
let token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $token } },
}
let local = server spawn --name local --config {
	remotes: { default: { token: $token, url: $remote.url } },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			console.log("ready");
			await tg.sleep(300);
		}
	',
}
let watch = checkpoint watch process.wait.attach --url $remote.url --token $token
let build = job spawn { tg --url $local.url build --remote $path | complete | ignore }
let hit = checkpoint wait $watch
let process = $hit.params.process
checkpoint unwatch $watch
success (timeout 30s tg --url $remote.url --token $token log --no-timeout --length 6 $process | complete)

# Leave the build client attached and stop only the intermediary.
^kill -TERM $local.pid
wait_for_exit --timeout 30sec $local.pid
let outcome = timeout 30s tg --url $remote.url --token $token wait $process | from json
assert equal $outcome.exit 1
assert ($outcome.error? | is-not-empty)
