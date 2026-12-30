use ../../util/test.nu *

# All process readers decode inline metadata and empty attributes that mark serialized file contents.

let local = server spawn
let path = artifact {
	tangram.ts: '
		export default async function () {
			const script = `
				printf "%s" "$1" > "$TANGRAM_OUTPUT"
				if command -v xattr >/dev/null; then
					xattr -w "$2" "$3" "$TANGRAM_OUTPUT"
				else
					value=$(printf "%s" "$3" | od -An -tx1 | tr -d " \n")
					setfattr -n "$2" -v "0x$value" "$TANGRAM_OUTPUT"
				fi
				exit "\${4:-0}"
			`;
			const large = "x".repeat(70_000);
			for (const sandbox of [false]) {
				for (const [name, payload] of [
					["output", tg.Value.print(large)],
					["error", JSON.stringify({ message: "failed" })],
					["outcome", JSON.stringify({ exit: 0, output: large })],
				]) {
					for (const contents of [false, true]) {
						const expected = contents ? large : "inline";
						const value = name === "output" ? tg.Value.print(expected) : name === "outcome" ? JSON.stringify({ exit: 0, output: expected }) : payload;
						const child = await tg.spawn({
							executable: "sh",
							args: ["-c", script, "_", contents ? value : "ignored", `user.tangram.${name}`, contents ? "" : value],
						}).sandbox(sandbox);
						const outcome = await child.wait();
						if (name === "error") {
							tg.assert(outcome.error !== null);
							tg.assert(outcome.output === undefined);
						} else {
							tg.assert(outcome.error === null && outcome.exit === 0);
							tg.assert(outcome.output === expected);
						}
					}
				}
				for (const [data, exit] of [[{ exit: 0 }, 0], [{ exit: 0, output: null }, 0], [{ exit: 7 }, 0], [{ exit: 0 }, 7]]) {
					const child = await tg.spawn({
						executable: "sh",
						args: ["-c", script, "_", JSON.stringify(data), "user.tangram.outcome", "", String(exit)],
					}).sandbox(sandbox);
					const outcome = await child.wait();
					tg.assert(outcome.exit === exit);
					tg.assert(outcome.output === data.output);
				}
			}
			for (const sandbox of [false, true]) {
				const value = await tg.run(produce).sandbox(sandbox);
				tg.assert(value === large);
			}
			return "ok";
		}

		export function produce() { return "x".repeat(70_000); }
	'
}
let output = tg run --no-sandbox $path | complete
success $output
snapshot ($output.stdout | str trim) '"ok"'

# The Rust unsandboxed reader recognizes a combined outcome directly.
let input = artifact (file --xattrs { "user.tangram.outcome": '' } '{"exit":0,"output":"contents"}')
let output = tg run --no-sandbox --executable sh -- -c 'cp -a "$1" "$TANGRAM_OUTPUT"' _ $input | complete
success $output
snapshot ($output.stdout | str trim) '"contents"'

# The real exit status takes priority over a successful serialized outcome.
let output = tg run --no-sandbox --executable sh -- -c 'cp -a "$1" "$TANGRAM_OUTPUT"; exit 7' _ $input | complete
assert equal $output.exit_code 7
assert equal $output.stderr ""
assert equal $output.stdout "\"contents\"\n"

let input = artifact (file --xattrs { "user.tangram.outcome": '' } '{"exit":7,"output":"contents"}')
let output = tg run --no-sandbox --executable sh -- -c 'cp -a "$1" "$TANGRAM_OUTPUT"' _ $input | complete
success $output
snapshot ($output.stdout | str trim) '"contents"'

# An error and a value can coexist, and only a zero exit needs to be changed to failure.
let input = artifact (file --xattrs { "user.tangram.outcome": '' } '{"exit":0,"output":"partial","error":{"message":"custom failure"}}')
for code in [0 7] {
	let output = tg run -x sh -- -c 'cp -a "$1" "$TANGRAM_OUTPUT"; exit "$2"' _ $input $code | complete
	assert equal $output.exit_code (if $code == 0 { 1 } else { $code })
	assert equal $output.stdout "\"partial\"\n"
	assert ($output.stderr | str contains "custom failure")
}

# A failed checkout must preserve the artifact, process error and exit status.
let file = artifact (file "partial")
let id = tg checkin $file | referent node
let outcome = { exit: 7, output: { kind: object, value: $id }, error: { message: "primary failure" } }
let input = artifact (file --xattrs { "user.tangram.outcome": '' } ($outcome | to json))
let target = $file | path join blocked
let output = tg run $'--checkout=($target)' -x sh -- -c 'cp -a "$1" "$TANGRAM_OUTPUT"; exit 7' _ $input | complete
assert equal $output.exit_code 7
assert equal ($output.stdout | str trim) $id
assert ($output.stderr | str contains "primary failure") $output.stderr
assert ($output.stderr | str contains "failed to check out") $output.stderr
