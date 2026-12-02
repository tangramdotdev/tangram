use ../../util/test.nu *

# A runner configured with a list of remote names gets those remotes with their names and settings, has no default remote so that it connects to its local scheduler, and gives its remotes to its processes.

let local = server spawn --config {
	remotes: {
		bar: { url: "http://localhost:8888" },
		baz: { url: "http://localhost:7777" },
		foo: { url: "http://localhost:9999" },
	},
	runner: { remotes: [foo, bar] },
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
let process = tg build --detach --verbose $path | from json
timeout 30s tg log --no-timeout --length 1 $process.process | ignore
let token = tg log $process.process | str trim

# The process on the runner uses the runner's remotes.
let remotes = tg --token $token remote list --expand | from json | get data | select name url | sort-by name
let expected = [
	{ name: bar, url: "http://localhost:8888" },
	{ name: foo, url: "http://localhost:9999" },
]
assert equal $remotes $expected "the runner should have the listed remotes"

tg cancel $process.process $process.lease
tg wait $process.process
