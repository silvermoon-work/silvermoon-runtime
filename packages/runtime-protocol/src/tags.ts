import { checkData, fail, pass, read, record } from "./check.js";
import * as p from "./schema.js";
import * as v from "./views.js";

function date(value: unknown): boolean {
  if (
    typeof value !== "string" ||
    !/^\d{4}-\d{2}-\d{2}$/.test(value) ||
    value.length !== 10
  )
    return false;
  const year = Number(value.slice(0, 4));
  const month = Number(value.slice(5, 7));
  const day = Number(value.slice(8));
  if (year === 0 || month < 1 || month > 12 || day < 1) return false;
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  return (
    day <=
    (month === 2 ? (leap ? 29 : 28) : [4, 6, 9, 11].includes(month) ? 30 : 31)
  );
}

export function checkTagValue(definition: unknown, value: unknown) {
  const data = checkData(definition, "/definition");
  if (!data.ok) return data;
  const checked = read(p.tagDefinition, definition, "/definition");
  if (!checked.ok) return checked;
  const match = read(p.tagValue, value, "/value");
  if (!match.ok) return match;
  const { type, options } = checked.value;
  const valid =
    type === "flag"
      ? value === true
      : type === "string"
        ? typeof value === "string"
        : type === "number"
          ? typeof value === "number"
          : type === "enum"
            ? typeof value === "string" && options.includes(value)
            : date(value);
  return valid ? match : fail("tag.value", "/value", "标签值不符合定义");
}

export function checkBindingValues(
  method: string,
  params: object,
  value: unknown,
  path: string,
) {
  if (method === "tag.get") {
    const parsed = v.tagView.parse(value);
    for (const [index, binding] of parsed.bindings.items.entries()) {
      if (!checkTagValue(parsed.definition, binding.value).ok) {
        return fail(
          "tag.value",
          `${path}/bindings/items/${index}/value`,
          "标签值不符合定义",
        );
      }
    }
  }
  if (
    method === "tag.list" &&
    record(params) &&
    record(params["query"]) &&
    params["query"]["kind"] === "target"
  ) {
    for (const [index, binding] of v.tagBindings.parse(value).items.entries()) {
      if (!checkTagValue(binding.definition, binding.value).ok) {
        return fail(
          "tag.value",
          `${path}/items/${index}/value`,
          "标签值不符合定义",
        );
      }
    }
  }
  return pass(true);
}
