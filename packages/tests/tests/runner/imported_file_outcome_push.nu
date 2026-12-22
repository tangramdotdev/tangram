use ../../util/test.nu *
use ../../util/vfs.nu

vfs skip_unless_supported

let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	verification: { permissions: { initial: false, final: false } },
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner], vfs: true,
	verification: { permissions: { initial: false, final: false } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json

# Load the module on the runner without opening the file it imports.
let module = 'import file from "./hello.txt" with { type: "file" }; export default file;'
let warm = artifact {
	tangram.ts: 'import file from "./shared.tg.ts"; export default () => file instanceof tg.File;',
	shared.tg.ts: $module,
	hello.txt: 'hello',
}
let id = checkin push $remote $warm --token $alice.token
assert equal (tg --url $remote.url --token $alice.token build $id | str trim) 'true'

# A second process wraps the imported file in a directory that the runner must transfer.
let path = artifact {
	tangram.ts: 'import file from "./shared.tg.ts"; export default () => tg.directory({ file });',
	shared.tg.ts: $module,
	hello.txt: 'hello',
}
let id2 = checkin push $remote $path --token $alice.token
let started = checkpoint watch runner.process.outcome.sync.started --url $runner.url
let process = tg --url $remote.url --token $alice.token build --detach $id2 | referent node
checkpoint wait $started | ignore
let pushed = checkpoint watch runner.process.outcome.sync.finished --url $runner.url --params { process: $process }
checkpoint unwatch $started
let outcome = tg --url $remote.url --token $alice.token wait $process | from json
assert equal $outcome.exit 0
checkpoint wait $pushed | ignore
checkpoint unwatch $pushed
let dir = $outcome.output.value
let output = tg --url $remote.url --token $alice.token get --depth=inf --blobs $dir | complete
success $output 'the directory should reach the cloud with the imported file'
assert ($output.stdout | str contains hello) 'the transferred directory should contain hello'
