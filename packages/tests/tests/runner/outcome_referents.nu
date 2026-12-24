use ../../util/test.nu *

# Each process exposes all of its output files to its parent.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: { initial: false, final: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	verification: { permissions: { initial: false, final: false } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The root process is scheduled and builds a child on the shortcut path, and each returns an array of distinct files, so each process's data holds one object ID per file.
let count = 32
let module = 'export default async () => {
	const files = await tg.build(child);
	files.push(await tg.file("root"));
	return files;
};

export const child = async () => {
	const files = [];
	for (let i = 0; i < COUNT; i++) {
		files.push(await tg.file("file " + i));
	}
	return files;
};
' | str replace 'COUNT' ($count | into string)
let path = artifact { tangram.ts: $module }
let watch = tg --url $runner.url checkpoint watch runner.process.outcome.sync.finished | from json | get watch
let referent = tg --url $local.url build --remote --detach $path
let process = $referent | referent node
success (tg --url $local.url wait $referent | complete) 'the build should finish'
success (tg --url $runner.url checkpoint wait --timeout 60s runner.process.outcome.sync.finished $watch | complete) 'the runner should push the outcome'
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.finished $watch
tg --url $remote.url --token $root_token index
tg --url $remote.url --token $root_token index
let root = tg --url $remote.url --token $alice.token process get --local $process | from json
let child = tg --url $remote.url --token $alice.token process children --local $process | from json | get 0.id
tg --url $remote.url --token $root_token index
let child = tg --url $remote.url --token $alice.token process get --local $child | from json
for data in [$root $child] {
	assert equal $data.status finished

	for item in $data.output {
		let id = $item.value
		success (tg --url $remote.url --token $alice.token get --bytes $id | complete)
	}
}
assert equal ($child.output | length) $count
