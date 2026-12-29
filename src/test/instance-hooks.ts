import type { Schema } from "@antelopejs/interface-database/schema";

/** Registers `before`/`after` hooks that create `instance`, insert `rows` into `table`, and destroy `instance` afterwards. */
export function useInstanceRows<
  Tables extends Record<string, object>,
  TableName extends keyof Tables & string,
>(
  schema: Schema<Tables>,
  instance: string,
  table: TableName,
  rows: Tables[TableName] | Tables[TableName][],
): void {
  before(async () => {
    await schema.createInstance(instance).run();
    await schema.instance(instance).table(table).insert(rows).run();
  });

  after(async () => {
    await schema.destroyInstance(instance).run();
  });
}
