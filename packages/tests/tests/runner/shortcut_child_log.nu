use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search --cloud
$env.TANGRAM_URL = $servers.local.url
let path = artifact {
	tangram.ts: 'export default async () => {
	const process = await tg.build(child).spawn();
	await process.wait();
	await process.load();
	const log = process.state?.log;
	if (!log || !(await log.text()).includes("child message")) {
		throw new Error("missing child log");
	}
};
export function child() {
	console.log("child message");
}',
}
let result = timeout 20s tg build --remote $path | complete
success $result 'the parent should read the child log'
