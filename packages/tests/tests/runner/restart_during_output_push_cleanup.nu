use ../../util/test.nu *

# A trusted runner that dies while pushing a finished child's output to the remote cleans up its previous sandboxes after it restarts and accepts new work, when permission searches are disabled on both the remote and the runner.

let searches = {
	ancestor: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	descendant: { max_depth: 0, max_edges: 0, max_nodes: 0 }
	subtree: { max_depth: 0, max_objects: 0, max_processes: 0 }
}
let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	checkpoints: true, multi_server: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	scheduler: { runner_ttl: 300 },
	verification: { permissions: { searches: { unnamed: { initial: $searches, final: $searches } } } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, id: $created.data.id, remote: "default", token: $created.token.string },
	verification: { permissions: { searches: { unnamed: { initial: $searches, final: $searches } } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The child's output contains a blob that only the runner creates.
let path = artifact {
	tangram.ts: 'import { child } from "./child.tg.ts";
export default async () => await tg.build(child);
',
	child.tg.ts: 'import "./tangram.ts";
export const child = async () => await tg.file("restart during output push");
',
}

# Hold the remote's store of the output blob, so the runner dies with the child's output push in progress.
let blob = tg --url $local.url put 'tg.blob("restart during output push")' | referent node
let store = tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blob } | to json --raw) | from json | get watch
let id = tg --url $local.url build --remote --detach $path | referent node
success (tg --url $remote.url --token $root_token checkpoint wait --timeout 60s sync.get.store.object $store | complete) "the runner must push the child's output"

let pid = server_pid $runner.directory
kill --signal 9 $pid
wait_for_exit $pid "the runner must exit"
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $store
let runner = server start $runner

let trivial = artifact { tangram.ts: 'export default () => 42' }
success (timeout 60s tg --url $local.url build --remote $trivial | complete) "the restarted runner must accept work after cleanup"
let data = tg --url $remote.url --token $root_token get $id | from json
assert equal $data.status "finished"
