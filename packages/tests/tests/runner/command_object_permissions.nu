use ../../util/test.nu *

# A remote build succeeds on a trusted runner whose permission search budget is smaller than the package, so reads of the command's objects must be authorized by permissions.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	multi_server: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
	tracing: { filter: 'tangram=info', stderr_format: 'json' },
	verification: {
		permissions: {
			searches: {
				unnamed: {
					final: {
						ancestor: { max_depth: 1, max_edges: 1, max_nodes: 1 }
						descendant: { max_depth: 1, max_edges: 1, max_nodes: 1 }
						subtree: { max_objects: 1 }
					}
					initial: {
						ancestor: { max_depth: 1, max_edges: 1, max_nodes: 1 }
						descendant: { max_depth: 1, max_edges: 1, max_nodes: 1 }
						subtree: { max_objects: 1 }
					}
				}
			}
		}
	},
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The two modules import each other so they are checked in as a graph. The parent passes an object it creates to its child, so the runner must push the child's command, and the parent reads its child's directory output.
let path = artifact {
	tangram.ts: 'import "./args.tg.ts";
export default async () => {
	const file = await tg.file("hello");
	const directory = await tg.build(child, file);
	return await directory.get("file");
};
export const child = (file: tg.File) => tg.directory({ file });
',
	args.tg.ts: 'import "./util.tg.ts";
export const args = 1;
',
	util.tg.ts: 'import "./args.tg.ts";
export const util = 2;
',
}

let output = tg --url $local.url build --remote $path | complete
success $output "the build should succeed"
