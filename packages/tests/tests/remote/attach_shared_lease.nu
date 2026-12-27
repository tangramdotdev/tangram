use ../../util/test.nu *

# Two routes to a running process share the caller's lease. Only the selected connection may release it.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url }, second: { url: $remote.url } } },
}
let path = artifact {
	tangram.ts: '
		export default async () => {
			const child = await tg.spawn`read line; echo "$line"`
				.stdin("pipe")
				.stdout("pipe")
				.stderr("null")
				.sandbox()
				.location({ components: [{ name: "default" }] })
				.connection("run");
			await child.detach();
			tg.assert(typeof child.id === "string");
			const attached = await tg.Process.attach(child.id, { lease: child.lease });
			const [, text, outcome] = await Promise.all([
				attached.stdin.writeAll(tg.encoding.utf8.encode("hello\n")),
				attached.stdout.text(),
				attached.wait(),
			]);
			tg.assert(outcome.exit === 0);
			return text;
		};
	'
}
let output = timeout 30s tg --url $local.url run $path | complete
success $output
assert equal ($output.stdout | from json) "hello\n"
