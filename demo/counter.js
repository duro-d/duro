export async function init(ctx, input) {
  const {start = 0} = input ?? {};
  if (!Number.isSafeInteger(start)) ctx.reject("start должен быть безопасным целым числом");
  await ctx.storage.put("count", start);
}

export const methods = {
  async add(ctx, input) {
    const by = input?.by;
    if (!Number.isSafeInteger(by)) ctx.reject("by должен быть безопасным целым числом");
    const count = (await ctx.storage.get("count")) + by;
    if (!Number.isSafeInteger(count)) ctx.reject("Сумма вне диапазона безопасных целых чисел");
    await ctx.storage.put("count", count);
    return count;
  },

  async value(ctx) {
    return ctx.storage.get("count");
  }
};
