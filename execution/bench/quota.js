export async function init(ctx) {
  await ctx.storage.put("remaining", 10000);
  await ctx.storage.put("pad", "x".repeat(1005));
}

export const methods = {
  async spend(ctx, { amount, iterations }) {
    const current = await ctx.storage.get("remaining");
    if (current < amount) ctx.reject("Insufficient quota");
    const remaining = current - amount;
    let check = remaining;
    for (let i = 0; i < iterations; ++i) {
      check = Math.imul(check ^ i, 1664525) + 1013904223 | 0;
    }
    await ctx.storage.put("remaining", remaining);
    return { remaining, check };
  }
};
