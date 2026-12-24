import type { Document } from "mongodb";

import { type DecodedOperand, isDocument, isString, ownEntry } from "./utils";

/** The stages of a group mapper around the `$group` its fields share. */
export interface GroupMapperStages {
  /** Row-wise stages that only write their field's temporaries, so every row reaches the `$group`. */
  beforeGroup: Document[];
  /** The fields' accumulators, merged into the shared `$group`. */
  accumulators: Document;
  /** Stages that rewrite each field's value once the `$group` has reduced it. */
  afterGroup: Document[];
}

/** The fields an `$addFields` stage writes, none for any other stage. */
function Written(stage: Document): Document {
  const body: unknown = ownEntry(stage, "$addFields");
  return isDocument(body) ? body : {};
}

/** Whether a string in `value` passes `test`. */
export function Holds(
  value: DecodedOperand,
  test: (text: string) => boolean,
): boolean {
  if (isString(value)) {
    return test(value);
  }
  return (
    isDocument(value) &&
    Object.values(value).some((part: DecodedOperand) => Holds(part, test))
  );
}

/** `stage` with each path that starts with `prefix` read below `root` instead. */
function Rebase(stage: Document, prefix: string, root: string): Document {
  const below = root === "$$ROOT" ? "$" : `${root}.`;
  const rebase = (value: DecodedOperand): DecodedOperand => {
    if (isString(value)) {
      const text: string = value;
      return text.startsWith(prefix)
        ? `${below}${text.slice(prefix.length)}`
        : text;
    }
    if (Array.isArray(value)) {
      return value.map(rebase);
    }
    return isDocument(value) &&
      Object.getPrototypeOf(value) === Object.prototype
      ? Rebase(value, prefix, root)
      : value;
  };
  return Object.fromEntries(
    Object.entries(stage).map(([name, value]: [string, DecodedOperand]) => [
      name,
      name === "$literal" ? value : rebase(value),
    ]),
  );
}

/**
 * `stages` reading the rows under `root` instead of the copy `field`, or undefined when the field
 * needs its copy: it reads a row whole, or runs a stage other than `$addFields` before it writes it.
 */
export function ReadInPlace(
  field: string,
  { beforeGroup, accumulators, afterGroup }: GroupMapperStages,
  root: string,
): GroupMapperStages | undefined {
  const written = beforeGroup.findIndex((stage) =>
    Object.hasOwn(Written(stage), field),
  );
  const early = written < 0 ? beforeGroup : beforeGroup.slice(0, written + 1);
  const whole = `$${field}`;
  if (
    !early.every((stage) => "$addFields" in stage) ||
    Holds(written < 0 ? [early, accumulators] : early, (text) => text === whole)
  ) {
    return undefined;
  }
  const rebase = (stage: Document) => Rebase(stage, `${whole}.`, root);
  return {
    beforeGroup: [...early.map(rebase), ...beforeGroup.slice(early.length)],
    accumulators: written < 0 ? rebase(accumulators) : accumulators,
    afterGroup,
  };
}

/**
 * The row stages of all the fields. An `$addFields` of a field reads and writes that field's
 * temporaries only, so when every stage is one, those at the same position run as one stage.
 */
export function JoinRowStages(fields: Document[][]): Document[] {
  if (!fields.flat().every((stage) => "$addFields" in stage)) {
    return fields.flat();
  }
  const joined: Document[] = [];
  for (const stages of fields) {
    for (const [at, stage] of stages.entries()) {
      joined[at] = {
        $addFields: { ...Written(joined[at] ?? {}), ...Written(stage) },
      };
    }
  }
  return joined;
}
