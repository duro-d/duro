// Capture intrinsics and the local ops before evaluating the application.
// This function is held by Rust, never installed on the global object.
(() => {
  "use strict";
  const { op_duro_get: get, op_duro_write: write, op_duro_abort: abort,
          op_duro_reject: reject, op_duro_pending: pending } = Deno.core.ops;
  for (const name of ["Deno", "__bootstrap", "console", "queueMicrotask",
                      "WebAssembly", "SharedArrayBuffer", "Atomics"]) {
    // A snapshot can have a Deno wrapper shadowing a native V8 binding.
    for (let i = 0; i < 2 && name in globalThis; i++) {
      if (!Reflect.deleteProperty(globalThis, name)) throw Error("unsafe global");
    }
    if (name in globalThis) throw Error("unsafe global");
  }
  const { parse, stringify } = JSON;
  const { freeze, getOwnPropertyNames, getPrototypeOf, getOwnPropertyDescriptor: descriptor } = Object;
  const { ownKeys, apply, construct } = Reflect;
  // Resizable backing stores use V8's page allocator, bypassing the
  // per-isolate ArrayBuffer allocator. Expose only fixed-size buffers.
  const fixedBuffer = new Proxy(ArrayBuffer, {
    construct(target, args, newTarget) {
      if (args[1]?.maxByteLength !== undefined) throw TypeError("fixed buffers only");
      return construct(target, [args[0]], newTarget);
    }
  });
  ArrayBuffer.prototype.constructor = fixedBuffer;
  globalThis.ArrayBuffer = fixedBuffer;
  const { isArray } = Array;
  const { isFinite } = Number;
  const plain = Object.prototype;
  const text = String.prototype.isWellFormed;
  const functionText = Function.prototype.toString;
  const matches = RegExp.prototype.test;
  const generator = getPrototypeOf(function* () {});
  const asyncGenerator = getPrototypeOf(async function* () {});

  // typeof alone also admits classes and functions returning iterators.
  function handler(fn) {
    if (typeof fn !== "function") return false;
    const proto = getPrototypeOf(fn);
    if (proto === generator || proto === asyncGenerator) return false;
    return !apply(matches, /^class\b(?!\s*\()/, [apply(functionText, fn, [])]);
  }

  function validString(value) {
    return typeof value === "string" && apply(text, value, []);
  }
  const fail = () => {
    abort();
    throw TypeError("expected a JSON value");
  };

  // Reject lossy conversions such as a dropped function property, a sparse
  // array, dates, custom toJSON, non-finite numbers and accessors.
  function check(value) {
    if (value === null || typeof value === "boolean" || validString(value)) return;
    if (typeof value === "number" && isFinite(value)) return;
    if (typeof value !== "object" || typeof value.toJSON === "function") fail();
    const array = isArray(value);
    const proto = getPrototypeOf(value);
    if (!array && proto !== plain && proto !== null) fail();
    const keys = ownKeys(value);
    if (array && keys.length !== value.length + 1) fail();
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      if (array && key === "length") continue;
      if (!validString(key) || (array && key !== "" + i)) fail();
      const prop = descriptor(value, key);
      if (!prop.enumerable || !("value" in prop)) fail();
      check(prop.value);
    }
  }

  function encode(value) {
    try {
      check(value);
      return stringify(value);
    } catch {
      fail();
    }
  }

  function keyOf(key) {
    if (!validString(key)) fail();
    return key;
  }

  // There is exactly one call per isolate. Once the handler has returned,
  // only an unsettled handler Promise keeps its context alive.
  let running = false, returned;
  function requireActive() {
    if (!running && !pending(returned)) fail();
  }
  const storage = freeze({
    async get(key) {
      requireActive();
      const value = get(keyOf(key));
      return value === "" ? undefined : parse(value);
    },
    async put(key, value) {
      requireActive();
      const json = encode(value);
      requireActive();
      if (!write(keyOf(key), json)) throw RangeError("storage limit");
    },
    async delete(key) {
      requireActive();
      if (!write(keyOf(key), "")) throw RangeError("storage limit");
    }
  });

  return async (module, spec) => {
    const { names, call } = parse(spec);
    const methods = module.methods;
    if (getOwnPropertyNames(module).length !== 2 || !handler(module.init) || !methods ||
        typeof methods !== "object" || isArray(methods) ||
        ownKeys(methods).length !== names.length) throw TypeError("invalid exports");
    for (let i = 0; i < names.length; i++) {
      if (!handler(descriptor(methods, names[i])?.value))
        throw TypeError("invalid method");
    }
    if (!call) return "null";
    const ctx = freeze({
      objectId: call.id,
      storage,
      reject(message) {
        requireActive();
        if (!validString(message)) fail();
        reject(message);
        throw Error("domain rejection");
      }
    });
    const fn = call.method === null ? module.init : descriptor(methods, call.method).value;
    running = true;
    try {
      returned = apply(fn, undefined, [ctx, parse(call.input)]);
    } finally {
      running = false;
    }
    const value = await returned;
    return encode(value === undefined ? null : value);
  };
})()
