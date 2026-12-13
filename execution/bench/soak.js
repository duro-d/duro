export async function init(ctx) {
  await ctx.storage.put("remaining", 1000000);
  await ctx.storage.put("pad", "x".repeat(1003));
}

export const methods = {
  async spend(ctx) {
    const next = await ctx.storage.get("remaining") - 1;
    let check = next;
    for (let i = 0; i < 250000; ++i) check = Math.imul(check ^ i, 1664525) + 1013904223 | 0;
    await ctx.storage.put("remaining", next);
    return [next, check];
  }
};
