import { packageTask, tools } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"javascript",
	"check",
	tools.javascript,
	(js) => tg.run`${js("tsc")} && ${js("oxlint")} ./src/main.ts`,
);

export const format = packageTask(
	"javascript",
	"format",
	tools.javascript,
	(js) => tg.run`${js("oxfmt")} --write ./src/tangram.d.ts ./src/main.ts`,
);
