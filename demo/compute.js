export async function init(ctx) {
  await ctx.storage.put("seed", 123456789);
  await ctx.storage.put("inside", 0);
  await ctx.storage.put("samples", 0);
  await ctx.storage.put("steps", 0);
  await ctx.storage.put("estimate", 0);
}

export const methods = {
  async step(ctx, input) {
    const ms = input?.ms;
    if (!Number.isInteger(ms) || ms < 100 || ms > 400) {
      ctx.reject("Шаг должен длиться от 100 до 400 мс");
    }
    let seed = await ctx.storage.get("seed");
    let inside = await ctx.storage.get("inside");
    let samples = await ctx.storage.get("samples");
    const steps = (await ctx.storage.get("steps")) + 1;

    // xorshift32. После переноса продолжаем с сохранённого состояния генератора.
    function random() {
      seed ^= seed << 13;
      seed ^= seed >>> 17;
      seed ^= seed << 5;
      return (seed >>> 0) / 4294967296;
    }

    // Доля точек единичного квадрата внутри четверти круга приближается к π/4.
    const end = Date.now() + ms;
    do {
      for (let i = 0; i < 4096; i++) {
        const x = random(), y = random();
        if (x * x + y * y <= 1) inside++;
      }
      samples += 4096;
    } while (Date.now() < end);

    const estimate = 4 * inside / samples;
    await ctx.storage.put("seed", seed);
    await ctx.storage.put("inside", inside);
    await ctx.storage.put("samples", samples);
    await ctx.storage.put("steps", steps);
    await ctx.storage.put("estimate", estimate);
    return {samples, estimate, steps};
  },

  async getSummary(ctx) {
    return {
      samples: await ctx.storage.get("samples"),
      estimate: await ctx.storage.get("estimate"),
      steps: await ctx.storage.get("steps")
    };
  }
};
