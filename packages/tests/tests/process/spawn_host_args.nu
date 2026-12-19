use ../../util/test.nu *

let local = server spawn
let path = artifact {
	tangram.ts: '
		export default async () => {
			const functionArg = await tg.Command.javascriptArg(child, []);
			tg.assert(functionArg.command.host === undefined);
			const shellArg = await tg.Process.spawnArg({ executable: "sh", args: ["-c", "true"], sandbox: true });
			tg.assert(shellArg.command.host === undefined);
			const functionSpawn = await tg.Process.spawnArg({ ...functionArg, sandbox: true });
			tg.assert(functionSpawn.command.host === undefined);
			const explicit = await tg.Process.spawnArg({ ...functionArg, host: "explicit-host", sandbox: true });
			tg.assert(explicit.command.host === "explicit-host");
			const command = await tg.Command.javascript(child, []);
			const materialized = await tg.Process.spawnArg({ command, sandbox: true });
			tg.assert(materialized.command.host === tg.host.current);
			return "ok";
		};
		export const child = () => "child";
	',
}
assert equal (tg --url $local.url build $path | from json) ok
