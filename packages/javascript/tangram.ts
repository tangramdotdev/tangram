import { packageTask } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"javascript",
	"check",
	(js) => tg.run`${js("tsc")} && ${js("oxlint")} ./src/main.ts`,
);

export const format = packageTask(
	"javascript",
	"format",
	(js) => tg.run`${js("oxfmt")} --write ./src/tangram.d.ts ./src/main.ts`,
);
