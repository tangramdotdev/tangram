use ../../util/test.nu *

# A new build of an unrelated module leaves the consumer command ID unchanged.

let local = server spawn --now 2026-01-01T00:00:00Z

let path = artifact {
	tangram.ts: r#'
		import { consumer, producer } from "./build.tg.ts";
		export const unrelated = "one";
		export default async function () {
			const source = await tg.build(producer).named("producer");
			return await tg.build(consumer, { source }).named("consumer");
		}
	'#
	build.tg.ts: r#'
		export function producer() { return tg.directory({ "a.txt": "a" }); }
		export function consumer(arg) { return tg.file("consumed"); }
	'#
}

let first = tg build --detach --verbose $path | from json
tg wait $first.process | complete
let first_consumer = tg process children $first.process | from json | get 1 | get process | referent node
let first_command = tg process get $first_consumer | from json | get command

advance_time $local 2sec

# Edit an unrelated module and rebuild.
'
	import { consumer, producer } from "./build.tg.ts";
	export const unrelated = "two";
	export default async function () {
		const source = await tg.build(producer).named("producer");
		return await tg.build(consumer, { source }).named("consumer");
	}
' | save --force $"($path)/tangram.ts"

let second = tg build --detach --verbose $path | from json
tg wait $second.process | complete
let second_consumer = tg process children $second.process | from json | get 1 | get process | referent node
let second_command = tg process get $second_consumer | from json | get command

assert equal $first_command $second_command
assert equal $first_consumer $second_consumer "the unchanged consumer must hit the process cache"
