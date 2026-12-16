use ../../util/test.nu *

# An unsandboxed inline spawn requires permission to read the executable.

const javascript_path = path self '../../../javascript'

let root = random chars
let local = server spawn --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}

let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json

# Create a private executable.
let producer = artifact {
	tangram.ts: '
		export default async function () {
			const executable = await tg.file("#!/bin/sh\nif [ \"$FAST\" = 1 ]; then exit 0; fi\nIFS= read -r input\n[ \"$input\" = \"input data\" ]", { executable: true });
			await tg.Value.store(executable);
			return {
				executable: { node: executable.id },
			};
		}
	'
}
let inputs = tg --token $alice.token build $producer | from json
let executable_referent = $inputs.executable
failure (tg --token $bob.token get $executable_referent.node | complete) 'Bob must not have a direct grant for the executable'

# Disable permission searches.
let config = $local.config | merge deep {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
}
$config | to json | save --force $local.config_path
let server = $local | upsert config $config
let server = server restart $local

# Unsandboxed spawning happens in the client, not on the server.
cd $javascript_path
for mode in [none executable] {
 if $mode == executable {
  tg --token $root grant $bob.user.id object_subtree $executable_referent.node
  tg --token $root index --database
 }
	let output = with-env { TANGRAM_TOKEN: $bob.token, EXECUTABLE_REFERENT: ($executable_referent | to json --raw) } {
		node --input-type=module -e '
			import * as tg from "@tangramdotdev/client";
			const decoder = new TextDecoder();
			const encoder = new TextEncoder();
			tg.setEncoding({
				json: { decode: JSON.parse, encode: JSON.stringify },
				utf8: { decode: (value) => decoder.decode(value), encode: (value) => encoder.encode(value) },
			});
			tg.setProcess({
				args: process.argv.slice(2),
				cwd: process.cwd(),
				env: Object.fromEntries(Object.entries(process.env).filter(([, value]) => value !== undefined)),
				executable: process.execPath,
			});
			const referent = JSON.parse(process.env.EXECUTABLE_REFERENT);
			const executable = tg.File.withId(referent.node);
			const child = await tg.spawn({ env: { FAST: "1" }, executable }).stdio("null");
			const outcome = await child.wait();
			if (outcome.exit !== 0) throw new Error("the process failed");
			process.stdout.write("spawned");
			process.exit(0);
		' | complete
	}
	if $mode == none {
		failure $output 'the unsandboxed inline command without the executable grant must not be authorized'
	} else {
		success $output 'the unsandboxed inline command with the executable grant must be authorized'
		assert equal $output.stdout 'spawned'
	}
}
