use ../../util/test.nu *

# A runner configured with remotes set to true gets one remote named default with the settings of the remote named default, connects to its scheduler through it, and gives it to its processes.

let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { multi_server: true },
	authentication: { root: { token: $root_token } },
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: {
		default: { token: $created.token.token, url: $remote.url },
		other: { url: "http://localhost:9999" },
	},
	runner: { id: $created.data.id, remotes: true, token: $created.token.token },
}

# Run a process on the runner that logs its token and stays alive.
let path = artifact {
	tangram.ts: '
		export default async function () {
			console.log(tg.process.env.TANGRAM_TOKEN);
			await tg.sleep(60);
		}
	'
}
let id = checkin push $remote $path --token $root_token
let process = tg --url $remote.url --token $root_token build --no-tokens --detach --verbose $id | from json
timeout 30s tg --url $remote.url --token $root_token log --no-timeout --length 1 $process.process | ignore
let token = tg --url $remote.url --token $root_token log $process.process | str trim

# The process on the runner uses the runner's remotes.
let remotes = tg --url $runner.url --token $token remote list --expand | from json | get data | select name url
assert equal $remotes [{ name: default, url: $remote.url }] "the runner should have one remote named default"

tg --url $remote.url --token $root_token cancel $process.process $process.lease
tg --url $remote.url --token $root_token wait $process.process
