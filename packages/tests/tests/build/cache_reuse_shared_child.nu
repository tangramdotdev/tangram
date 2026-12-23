use ../../util/test.nu *

# Two different builds that depend on the same child reuse the cached child process rather than re-running it.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export function shared() { return tg.file("shared_output"); }
		export async function first() {
			const process = await tg.build(shared).named("first name").spawn();
			tg.assert(process.name.custom === "first name");
			tg.assert(process.cached === false);
			await process.output();
			return "first";
		}
		export async function second() {
			const process = await tg.build(shared).named("second name").spawn();
			tg.assert(process.name.custom === "second name");
			tg.assert(process.cached === true);
			await process.output();
			return "second";
		}
	',
}

let first = tg build --detach --raw $"($path)#first" | from json
success (tg wait $first.process | complete)
let first_shared = tg process children --columns id,cached,name $first.process | from json | get 0

let second = tg build --detach --raw $"($path)#second" | from json
success (tg wait $second.process | complete)
let second_shared = tg process children --columns id,cached,name $second.process | from json | get 0

assert equal $first_shared.name.custom "first name"
assert equal $second_shared.name.custom "second name"
assert equal $second_shared.cached true
assert equal $first_shared.id $second_shared.id "the shared child should be reused across the two builds"
