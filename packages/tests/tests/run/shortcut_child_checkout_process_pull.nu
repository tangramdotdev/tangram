use ../../util/test.nu *

# A sandboxed child checkout must use a process-aware pull when local authorization is insufficient.
# The first run stores the child command and its executable on the runner. The second run holds command sync while the runner indexes the command permissions.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	roles: [api indexer scheduler]
}

let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true }
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } }
	roles: [api indexer runner]
	runner: { id: $created.data.id, remote: "default", token: $created.token.token }
}

let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } }
}

let path = artifact {
	"example.tg.ts": '
		export default async () => {
			// Exercise the standalone spawn endpoint, whose runner shortcut syncs the command.
			let command = await tg.Command.javascript(child, []);
			await command.node.store();
			let object = await command.node.object();
			let arg = {
				args: object.args.map(tg.Command.Value.toData),
				executable: { node: tg.Command.Executable.toData(object.executable) },
				host: object.host,
			};
			// Spawn the child without the cache, so that the second run executes the child again instead of reusing the child of the first run.
			let stream = await tg.client.spawnProcess({
				cached: false,
				command: { node: arg, options: command.options },
				sandbox: {}, stderr: "log", stdin: "null", stdout: "log",
			});
			for await (let event of stream) {
				if (event.kind !== "output") continue;
				let output = event.value;
				tg.assert(typeof output.process === "string");
				let outcome = await tg.client.waitProcess(output.process, {
					lease: output.lease ?? null,
					location: output.location == null ? null : tg.Location.Arg.fromLocation(output.location),
					tokens: output.tokens ?? {},
				});
				tg.assert(outcome.exit === 0);
				return;
			}
			throw new Error("expected a spawn output");
		};

		export const child = () => undefined;
	'
}

let module = $"($path)/example.tg.ts"

# Run once and wait for the child command permissions to be indexed.
let initial_index_watch = (
	tg --url $runner.url checkpoint watch index.write.finished --params '{"command_object_permission":true}'
	| from json
	| get watch
)
let initial_run = job spawn {
	let job_id = job id
	let output = tg --url $local.url run --cached=false --no-tty --remote --user $alice.user.id $module | complete
	$output | job send --tag $job_id 0
}
let output = tg --url $runner.url checkpoint wait --timeout 30s index.write.finished $initial_index_watch | complete
success $output "the initial child command permissions should finish indexing"
tg --url $runner.url checkpoint continue index.write.finished $initial_index_watch 0
tg --url $runner.url checkpoint unwatch index.write.finished $initial_index_watch
let output = try { job recv --tag $initial_run --timeout 30sec } catch { null }
if $output == null {
	error make { msg: "the initial run did not complete" }
}
success $output "the initial process should succeed"

# Hold the reused child command until its permissions are indexed.
let command_sync_watch = (
	tg --url $runner.url checkpoint watch runner.process.command.sync.started
	| from json
	| get watch
)
let index_batch_watch = (
	tg --url $runner.url checkpoint watch index.write.finished --params '{"command_object_permission":true}'
	| from json
	| get watch
)
let run = job spawn {
	let job_id = job id
	let output = tg --url $local.url run --cached=false --no-tty --remote --user $alice.user.id $module | complete
	$output | job send --tag $job_id 0
}
let output = tg --url $runner.url checkpoint wait --timeout 30s index.write.finished $index_batch_watch | complete
success $output "the child command permissions should finish indexing"
tg --url $runner.url checkpoint continue index.write.finished $index_batch_watch 0
tg --url $runner.url checkpoint unwatch index.write.finished $index_batch_watch
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.command.sync.started $command_sync_watch | complete
success $output "the child command sync should start"
tg --url $runner.url checkpoint continue runner.process.command.sync.started $command_sync_watch 0
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $command_sync_watch

let output = try { job recv --tag $run --timeout 30sec } catch { null }
if $output == null {
	error make { msg: "the run did not complete after the checkpoints continued" }
}
success $output "the sandboxed child process should succeed after its command permissions are indexed"
