import * as tg from "../index.ts";

export type Outcome = {
	checksum: tg.Checksum | null;
	error: tg.Error | null;
	exit: number;
	output?: tg.Value;
};

export namespace Outcome {
	export type Data = {
		checksum?: tg.Checksum | null;
		error?: tg.Error.Data | tg.Error.Id | null;
		exit: number;
		output?: tg.Value.Data;
	};

	export let applyAncestors = (
		outcome: Pick<Outcome, "error" | "output">,
		id: tg.Process.Id,
	) => {
		let objects =
			outcome.output === undefined ? [] : tg.Value.objects(outcome.output);
		if (outcome.error !== null) {
			let object = outcome.error.state.object;
			if (object === null) objects.push(outcome.error);
			else objects.push(...tg.Object.Object.children(object));
		}
		tg.Object.State.applyAncestors(objects, [id]);
	};

	export let fromData = (
		data: tg.Process.Outcome.Data,
		process?: number | tg.Process.Id,
	): tg.Process.Outcome => {
		let outcome: Outcome = {
			checksum: data.checksum ?? null,
			error:
				data.error !== undefined && data.error !== null
					? tg.Error.fromData(data.error)
					: null,
			exit: data.exit,
		};
		if ("output" in data) {
			outcome.output = tg.Value.fromData(data.output);
		}
		if (typeof process === "string") applyAncestors(outcome, process);
		return outcome;
	};

	export let toData = (value: Outcome): Data => {
		let outcome: Data = {
			exit: value.exit,
		};
		if (value.checksum !== null) {
			outcome.checksum = value.checksum;
		}
		if (value.error !== null) {
			outcome.error = tg.Error.toDataOrId(value.error);
		}
		if (value.output !== undefined) {
			outcome.output = tg.Value.toData(value.output);
		}
		return outcome;
	};
}
