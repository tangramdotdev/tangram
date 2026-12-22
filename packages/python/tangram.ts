import { packageTask, tools } from "../../scripts/context.tg.ts";

export const check = packageTask(
	"python",
	"check",
	tools.pythonChecks,
	() =>
		tg.run`python -m ruff check . src && ty check src && python -X pycache_prefix=../../target/pycache -m compileall -q src`,
);

export const format = packageTask(
	"python",
	"format",
	tools.pythonChecks,
	() => tg.run`python -m ruff format .`,
);
