// Вариант execution/bench/quota.js с запасом для длинного прогона одного ID.
export async function init(ctx) {
  await ctx.storage.put("remaining", 1000000000);
  await ctx.storage.put("pad", "x".repeat(1000));
}

export const methods = {
  async spend(ctx, { iterations, seed }) {
    const remaining = await ctx.storage.get("remaining") - 1;
    if (remaining < 0) ctx.reject("Insufficient quota");
    let check = seed;
    for (let i = 0; i < iterations; ++i) {
      check = Math.imul(check ^ i, 1664525) + 1013904223 | 0;
    }
    await ctx.storage.put("remaining", remaining);
    return { remaining, check };
  }
};
