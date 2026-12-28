/** A bounded regex subset evaluated as a bitset NFA, without backtracking. */
type Atom =
  | {
      readonly kind: "character";
      readonly ascii: Uint8Array;
      readonly expression: RegExp;
      readonly optional: boolean;
      readonly repeat: boolean;
    }
  | { readonly kind: "assertion"; readonly accepts: (line: string, at: number) => boolean };

const MAX_ALTERNATIVES = 16;
const MAX_STATES = 64;
const MAX_LINE_CHARS = 262_144;

const word = (character: string | undefined): boolean =>
  character !== undefined && /[a-zA-Z0-9_]/.test(character);

const buildAsciiTable = (expression: RegExp): Uint8Array => {
  const table = new Uint8Array(128);
  for (let code = 0; code < 128; code++) {
    if (expression.test(String.fromCharCode(code))) table[code] = 1;
  }
  return table;
};

/** Compile literals, character classes, anchors and one repetition per pattern. */
export const linearRegex = (pattern: string, ignoreCase: boolean): ((line: string) => boolean) => {
  if (pattern.length > 200) throw new Error("pattern exceeds 200 characters");
  // Syntax validation only: this expression is never executed.
  new RegExp(pattern, ignoreCase ? "i" : "");
  const alternatives: Atom[][] = [[]];
  let atoms = alternatives[0];
  if (atoms === undefined) throw new Error("missing pattern");
  let repetitions = 0;
  for (let at = 0; at < pattern.length;) {
    const start = at;
    const character = pattern[at++];
    if (character === "|") {
      if (alternatives.length >= MAX_ALTERNATIVES) {
        throw new Error(`pattern exceeds ${MAX_ALTERNATIVES} alternatives`);
      }
      atoms = [];
      alternatives.push(atoms);
      continue;
    }
    if (character === "(" || character === ")")
      throw new Error("groups are not supported; use a literal search");
    if (character === "^" || character === "$") {
      atoms.push({
        kind: "assertion",
        accepts:
          character === "^"
            ? (_line, index) => index === 0
            : (line, index) =>
                index === line.length ||
                (index === line.length - 1 && /[\n\r\u2028\u2029]/.test(line[index] ?? "")),
      });
      continue;
    }
    if (character === "[") {
      if (pattern[at] === "^") at++;
      while (at < pattern.length && pattern[at] !== "]") {
        if (pattern[at] === "\\") at++;
        at++;
      }
      if (pattern[at++] !== "]") throw new Error("unterminated character class");
    } else if (character === "\\") {
      const escaped = pattern[at++];
      if (escaped === "b" || escaped === "B") {
        atoms.push({
          kind: "assertion",
          accepts: (line, index) =>
            (word(line[index - 1]) !== word(line[index])) === (escaped === "b"),
        });
        continue;
      }
      if (escaped === undefined || /[0-9ckpP]/.test(escaped))
        throw new Error("unsupported escape; use a literal search");
      if (escaped === "x" || escaped === "u") {
        const length = escaped === "x" ? 2 : 4;
        if (!new RegExp(`^[0-9a-fA-F]{${length}}$`).test(pattern.slice(at, at + length)))
          throw new Error("unsupported escape");
        at += length;
      }
    } else if (character !== undefined && /[*+?{}]/.test(character)) {
      throw new Error("unexpected repetition");
    }
    const expression = new RegExp(`^(?:${pattern.slice(start, at)})$`, ignoreCase ? "i" : "");
    const ascii = buildAsciiTable(expression);
    let minimum = 1;
    let maximum = 1;
    const quantifier = pattern[at];
    if (quantifier !== undefined && /[*+?{]/.test(quantifier)) {
      if (++repetitions > 1) throw new Error("at most one repetition is supported");
      at++;
      if (quantifier === "*") {
        minimum = 0;
        maximum = Infinity;
      } else if (quantifier === "+") maximum = Infinity;
      else if (quantifier === "?") minimum = 0;
      else {
        const end = pattern.indexOf("}", at);
        const parts = /^(\d+)(?:,(\d*))?$/.exec(pattern.slice(at, end));
        if (end < 0 || parts === null) throw new Error("invalid repetition");
        minimum = Number(parts[1]);
        maximum = parts[2] === undefined ? minimum : parts[2] === "" ? Infinity : Number(parts[2]);
        at = end + 1;
        if (minimum > MAX_STATES || (maximum !== Infinity && maximum > MAX_STATES))
          throw new Error(`repetition exceeds ${MAX_STATES} states`);
      }
    }
    for (let index = 0; index < minimum; index++)
      atoms.push({ kind: "character", ascii, expression, optional: false, repeat: false });
    if (maximum === Infinity)
      atoms.push({ kind: "character", ascii, expression, optional: true, repeat: true });
    else
      for (let index = minimum; index < maximum; index++)
        atoms.push({ kind: "character", ascii, expression, optional: true, repeat: false });
    if (atoms.length > MAX_STATES) {
      throw new Error(`pattern exceeds ${MAX_STATES} states`);
    }
  }
  return (line) => {
    // Refuse to match lines over the cap rather than truncating (truncating
    // would invent false `$` end-of-line matches).
    if (line.length > MAX_LINE_CHARS) return false;
    const bounded = line;
    return alternatives.some((sequence) => {
      const len = sequence.length;
      // Bitset of up to MAX_STATES + 1 states stored in two 32-bit words + accept bit.
      let activeLo = 0;
      let activeHi = 0;
      for (let at = 0; at <= bounded.length; at++) {
        activeLo |= 1;
        let nextLo = 0;
        let nextHi = 0;
        const code = at < bounded.length ? bounded.charCodeAt(at) : -1;
        const ch = at < bounded.length ? bounded[at] : undefined;
        // Epsilon edges only point forward, so one ascending pass closes them.
        for (let index = 0; index <= len; index++) {
          const isActive =
            index < 32
              ? (activeLo & (1 << index)) !== 0
              : index < 64
                ? (activeHi & (1 << (index - 32))) !== 0
                : false;
          if (!isActive) continue;
          if (index === len) return true;
          const atom = sequence[index]!;
          const nextIdx = index + 1;
          if (atom.kind === "assertion") {
            if (atom.accepts(bounded, at)) {
              if (nextIdx === len) return true;
              if (nextIdx < 32) activeLo |= 1 << nextIdx;
              else activeHi |= 1 << (nextIdx - 32);
            }
          } else {
            if (atom.optional) {
              if (nextIdx === len) return true;
              if (nextIdx < 32) activeLo |= 1 << nextIdx;
              else activeHi |= 1 << (nextIdx - 32);
            }
            if (
              code >= 0 &&
              (code < 128 ? atom.ascii[code] === 1 : ch !== undefined && atom.expression.test(ch))
            ) {
              const target = atom.repeat ? index : nextIdx;
              if (target === len) return true;
              if (target < 32) nextLo |= 1 << target;
              else nextHi |= 1 << (target - 32);
            }
          }
        }
        activeLo = nextLo;
        activeHi = nextHi;
      }
      return false;
    });
  };
};
