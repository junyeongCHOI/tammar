/** The top functions of a fragment, built only if the condition holds. Each one takes its time to build on every call. */
export function only(condition: string, lua: string) {
  const names = [...lua.matchAll(/^local function (\w+)/gm)].map(m => m[1]);
  return `local ${names.join(',')}\nif ${condition} then\n${lua.replace(/^local function /gm, 'function ')}\nend`;
}

export const NOT_CONSUMING = "op~='e:claim' and op~='e:ack'";
