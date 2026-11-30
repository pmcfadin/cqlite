"""complexity_scan.py -- source scans for the cognitive-complexity ratchet (issues #4042, #4706).

Imported by scripts/ci/check-complexity.sh (function identity) and run by it as a script
(`suppressions` subcommand). Standard library only; no cargo.

IDENTITY (#4706 item 1). A function is keyed by the ENCLOSING ITEM PATH found by a token scan of
the source, never by an ordinal among siblings:
    mod:NAME / trait:NAME / impl:HEADER / fn:NAME / macro:NAME   joined with `/`, last element `fn:NAME`
    closures: ONE aggregate `<enclosing fn path>/closures:max` per fn (a nested fn is its own scope), whose
    score is the MAX over-threshold closure score in that fn. No ordinal, so deleting a closure cannot
    shift an identity. Accepted precision trade: once the max closure is deleted, a remaining closure may
    grow up to the old max undetected (the entry is a ceiling for the fn's closures, not a per-closure one). `impl:HEADER` is the impl header without its leading generic
    parameter list and without a `where` clause, spaces -> `_` (e.g. `impl:From<A>_for_X`).
Deleting a sibling, or an unscanned closure/macro site elsewhere, cannot move a key. Anything the scan
cannot resolve is a ScanError the caller turns into a REFUSAL (never a guess):
  * the diagnostic's (line, column) is not a `fn NAME` / closure `|` token (macro-generated code);
  * two items share one path+name in the file and their `#[cfg(..)]` attributes do not tell them apart
    (when they do, the key gets an `@cfg(..)` suffix on that element, e.g. `fn:export_data@cfg(feature="x")`);
  * a closure outside any fn (a static/const initializer);
  * the source does not lex/brace-balance.
The body brace of a fn/impl/trait/mod is the first `{` at paren/bracket depth 0 AND angle depth 0, so a
const-generic expression in the signature (`-> Foo<{ N + 1 }>`) is a plain block, not the body.
KNOWN LIMIT: a leading-pipe or-pattern at an expression start (`{ | A | B => ..`) is lexically a closure
start; it only matters if clippy reports a diagnostic at exactly that token, which it never does.
"""
import os
import re
import sys


class ScanError(Exception):
    pass


class Tok:
    __slots__ = ("kind", "text", "line", "col")

    def __init__(self, kind, text, line, col):
        self.kind, self.text, self.line, self.col = kind, text, line, col


PUNCT2 = ("->", "=>", "::", "||", "|=", "&&", "..")
IDENT_START = re.compile(r"[^\W\d]")
IDENT_CHARS = re.compile(r"\w")


def lex(src):
    toks = []
    i, n, line, ls = 0, len(src), 1, 0  # ls = index of the current line's first char

    def err(msg):
        raise ScanError("%s at line %d" % (msg, line))

    while i < n:
        c = src[i]
        if c == "\n":
            line += 1
            i += 1
            ls = i
            continue
        if c in " \t\r\f\v":
            i += 1
            continue
        col = i - ls + 1
        if src.startswith("//", i):
            j = src.find("\n", i)
            i = n if j < 0 else j
            continue
        if src.startswith("/*", i):
            depth = 1
            i += 2
            while i < n and depth:
                if src.startswith("/*", i):
                    depth += 1
                    i += 2
                elif src.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        line += 1
                        ls = i + 1
                    i += 1
            if depth:
                err("unterminated block comment")
            continue
        # raw / byte / c strings and raw identifiers
        m = re.match(r"(?:b|c)?r(#*)\"", src[i:i + 40]) if c in "brc" else None
        if m:
            hashes = m.group(1)
            end = '"' + hashes
            j = src.find(end, i + m.end())
            if j < 0:
                err("unterminated raw string")
            seg = src[i:j + len(end)]
            line += seg.count("\n")
            if "\n" in seg:
                ls = i + seg.rfind("\n") + 1
            toks.append(Tok("str", seg, line, col))
            i = j + len(end)
            continue
        if c in "bc" and src.startswith('"', i + 1):
            i += 1
            c = '"'
        if c == "b" and src.startswith("'", i + 1):
            i += 1
            c = "'"
        if c == '"':
            j = i + 1
            while j < n and src[j] != '"':
                if src[j] == "\\":
                    j += 1
                if j < n and src[j] == "\n":
                    line += 1
                    ls = j + 1
                j += 1
            if j >= n:
                err("unterminated string")
            toks.append(Tok("str", src[i:j + 1], line, col))
            i = j + 1
            continue
        if c == "'":
            if i + 1 < n and src[i + 1] == "\\":
                j = src.find("'", i + 3)
                if j < 0:
                    err("unterminated char literal")
                toks.append(Tok("str", "", line, col))
                i = j + 1
            elif i + 2 < n and src[i + 2] == "'" and src[i + 1] != "'":
                toks.append(Tok("str", "", line, col))
                i += 3
            else:
                j = i + 1
                while j < n and IDENT_CHARS.match(src[j]):
                    j += 1
                toks.append(Tok("life", src[i:j], line, col))
                i = max(j, i + 1)
            continue
        if IDENT_START.match(c):
            j = i
            if src.startswith("r#", i) and i + 2 < n and IDENT_START.match(src[i + 2]):
                j = i + 2
            k = j
            while k < n and IDENT_CHARS.match(src[k]):
                k += 1
            toks.append(Tok("id", src[j:k], line, col))
            i = k
            continue
        if c.isdigit():
            j = i
            while j < n and (IDENT_CHARS.match(src[j]) or (src[j] == "." and j + 1 < n and src[j + 1].isdigit())):
                j += 1
            toks.append(Tok("num", src[i:j], line, col))
            i = j
            continue
        two = src[i:i + 2]
        if two in PUNCT2:
            toks.append(Tok("p", two, line, col))
            i += 2
        else:
            toks.append(Tok("p", c, line, col))
            i += 1
    return toks


def _norm(tt):
    return re.sub(r"\s+", "_", "".join(t.text for t in tt))


# keywords after which a `|` starts a closure rather than being a binary/pattern `|`
CLOSURE_PREV_KW = {"move", "return", "break", "in", "else", "if", "match", "while", "let", "async",
                   "static", "yield", "await_never"}
ITEM_PREV_PUNCT = {";", "}", "{", "]"}
ITEM_PREV_KW = {"unsafe", "default"}


def _is_operand_end(t):
    if t is None:
        return False
    if t.kind in ("num", "str", "life"):
        return True
    if t.kind == "id":
        return t.text not in CLOSURE_PREV_KW
    return t.text in (")", "]", "}", "?")


def _impl_header(hdr):
    toks = list(hdr)
    if toks and toks[0].text == "<":  # drop the leading generic parameter list
        depth = 0
        for idx, t in enumerate(toks):
            if t.text == "<":
                depth += 1
            elif t.text == ">":
                depth -= 1
                if depth == 0:
                    toks = toks[idx + 1:]
                    break
    for idx, t in enumerate(toks):
        if t.kind == "id" and t.text == "where":
            toks = toks[:idx]
            break
    out, prev = [], None
    for t in toks:
        txt = t.text if t.kind in ("id", "num", "life") else (t.text or "\"")
        word = t.kind in ("id", "num", "life")
        kw = t.kind == "id" and t.text in ("for", "dyn")
        pkw = prev is not None and prev.kind == "id" and prev.text in ("for", "dyn")
        if prev is not None and ((prev.kind in ("id", "num", "life") and word) or kw or pkw):
            out.append("_")
        out.append(txt)
        prev = t
    return "".join(out)


class Scan:
    def __init__(self):
        self.fns = []        # dicts: name, line, col, path (tuple, ends with fn:NAME)
        self.closures = []   # dicts: line, col, enc (fn path tuple or None), enc_q
        self.supps = []      # dicts: line, token, inner, encl (item path tuple), follow ((kind, name) or None)


def scan_source(src):
    toks = lex(src)
    sc = Scan()
    stack = []      # frames: {"elem": str|None, "kind": ..., "closures": int}
    pending = None  # {"kind", "elem", "hdr", "depth"}
    prev = None
    i, n = 0, len(toks)

    cfgs = []  # `cfg(...)` attributes seen since the last item/brace

    def item_path():
        return tuple(f["elem"] for f in stack if f["elem"])

    def item_qpath():
        return tuple(f["elem"] + ("@" + f["cfg"] if f.get("cfg") else "") for f in stack if f["elem"])

    while i < n:
        t = toks[i]
        if t.kind == "p" and t.text == "#" and i + 1 < n and (
                toks[i + 1].text == "[" or (toks[i + 1].text == "!" and i + 2 < n and toks[i + 2].text == "[")):
            inner_attr = toks[i + 1].text == "!"
            jb = i + 2 if inner_attr else i + 1
            depth, k = 0, jb
            while k < n:
                if toks[k].kind == "p" and toks[k].text == "[":
                    depth += 1
                elif toks[k].kind == "p" and toks[k].text == "]":
                    depth -= 1
                    if depth == 0:
                        break
                k += 1
            if k >= n:
                raise ScanError("unterminated attribute at line %d" % t.line)
            for tok in attr_suppressions(toks[jb + 1:k]):
                sc.supps.append({"line": t.line, "token": tok, "inner": inner_attr, "encl": item_path(),
                                 "follow": None if inner_attr else
                                 (("param", "", 0, 0) if pending is not None else _follow(toks, k + 1)), "encl_q": item_qpath()})
        if pending is None and t.kind == "p" and t.text == "#" \
                and i + 1 < n and toks[i + 1].text == "[":
            depth, k = 0, i + 1
            while k < n:
                if toks[k].kind == "p" and toks[k].text == "[":
                    depth += 1
                elif toks[k].kind == "p" and toks[k].text == "]":
                    depth -= 1
                    if depth == 0:
                        break
                k += 1
            if k >= n:
                raise ScanError("unterminated attribute at line %d" % t.line)
            inner = toks[i + 2:k]
            if inner and inner[0].kind == "id" and inner[0].text == "cfg":
                cfgs.append(_norm(inner))
            i = k + 1
            continue
        if pending is None and t.kind == "p" and t.text in (";", "{", "}"):
            cfgs.clear()
        if pending is not None:
            if t.text in ("(", "[") and t.kind == "p":
                pending["depth"] += 1
            elif t.text in (")", "]") and t.kind == "p":
                pending["depth"] -= 1
            elif t.text == "<" and t.kind == "p":
                pending["angle"] += 1
            elif t.text == ">" and t.kind == "p" and pending["angle"] > 0:
                pending["angle"] -= 1      # `->` and `=>` are single tokens, so they never reach here
            elif t.text == "{" and t.kind == "p" and pending["depth"] == 0 and pending["angle"] == 0:
                elem = pending["elem"]
                if pending["kind"] == "impl":
                    elem = "impl:" + _impl_header(pending["hdr"])
                stack.append({"elem": elem, "kind": pending["kind"], "closures": 0, "cfg": pending.get("cfg", "")})
                pending = None
                prev = t
                i += 1
                continue
            elif t.text == ";" and t.kind == "p" and pending["depth"] == 0 and pending["angle"] == 0:
                pending = None
                prev = t
                i += 1
                continue
            if pending is not None:
                if pending["kind"] == "impl":
                    pending["hdr"].append(t)
                if t.text == "{" and t.kind == "p":      # a `{` inside the header (const generic expr)
                    stack.append({"elem": None, "kind": "block", "closures": 0})
                elif t.text == "}" and t.kind == "p":
                    if not stack:
                        raise ScanError("unbalanced `}` at line %d" % t.line)
                    stack.pop()
            prev = t
            i += 1
            continue
        if t.kind == "p":
            if t.text == "{":
                stack.append({"elem": None, "kind": "block", "closures": 0})
            elif t.text == "}":
                if not stack:
                    raise ScanError("unbalanced `}` at line %d" % t.line)
                stack.pop()
            elif t.text in ("|", "||") and not _is_operand_end(prev):
                enc = None
                for idx_f in range(len(stack) - 1, -1, -1):
                    if stack[idx_f]["kind"] == "fn":
                        sub = stack[:idx_f + 1]
                        enc = (tuple(f["elem"] for f in sub if f["elem"]),
                               tuple(f["elem"] + ("@" + f["cfg"] if f.get("cfg") else "") for f in sub if f["elem"]))
                        break
                sc.closures.append({"line": t.line, "col": t.col, "enc": enc[0] if enc else None,
                                    "enc_q": enc[1] if enc else None})
        elif t.kind == "id":
            nxt = toks[i + 1] if i + 1 < n else None
            if t.text == "fn" and nxt is not None and nxt.kind == "id":
                cfg = "&".join(cfgs)
                cfgs.clear()
                path = item_path() + ("fn:" + nxt.text,)
                qpath = item_qpath() + ("fn:" + nxt.text + ("@" + cfg if cfg else ""),)
                sc.fns.append({"name": nxt.text, "line": nxt.line, "col": nxt.col, "path": path, "qpath": qpath})
                pending = {"kind": "fn", "elem": "fn:" + nxt.text, "hdr": None, "depth": 0, "angle": 0, "cfg": cfg}
                prev = nxt
                i += 2
                continue
            if t.text in ("mod", "trait") and nxt is not None and nxt.kind == "id":
                pending = {"kind": t.text, "elem": "%s:%s" % (t.text, nxt.text), "hdr": None, "depth": 0, "angle": 0,
                           "cfg": "&".join(cfgs)}
                cfgs.clear()
                prev = nxt
                i += 2
                continue
            if t.text == "macro_rules" and i + 2 < n and toks[i + 1].text == "!" and toks[i + 2].kind == "id":
                pending = {"kind": "macro", "elem": "macro:" + toks[i + 2].text, "hdr": None, "depth": 0, "angle": 0}
                prev = toks[i + 2]
                i += 3
                continue
            if t.text == "impl" and (prev is None or (prev.kind == "p" and prev.text in ITEM_PREV_PUNCT)
                                     or (prev.kind == "id" and prev.text in ITEM_PREV_KW)):
                pending = {"kind": "impl", "elem": None, "hdr": [], "depth": 0, "angle": 0, "cfg": "&".join(cfgs)}
                cfgs.clear()
                prev = t
                i += 1
                continue
        prev = t
        i += 1
    if stack or pending is not None:
        raise ScanError("braces do not balance at end of file (%d open)" % len(stack))
    return sc


class FileIdentity:
    """Resolves a clippy diagnostic site to a baseline key for one source file."""

    def __init__(self, fname, src):
        self.fname = fname
        try:
            self.scan = scan_source(src)
        except ScanError as e:
            raise ScanError("%s: cannot scan the source (%s)" % (fname, e))
        self.by_path = {}
        for f in self.scan.fns:
            self.by_path.setdefault(f["path"], []).append(f)

    def _resolve(self, path, qpath):
        """The path to key by: the plain one when unique, else the cfg-qualified one when THAT is unique."""
        defs = self.by_path.get(path, [])
        if len(defs) == 1:
            return path
        qs = [d["qpath"] for d in defs]
        if len(defs) > 1 and len(set(qs)) == len(qs):
            return qpath
        raise ScanError("%s: AMBIGUOUS identity %s defined %d times (lines %s) and `#[cfg]` does not tell them "
                        "apart; it cannot be keyed without guessing" %
                        (self.fname, "/".join(path), len(defs), ",".join(str(d["line"]) for d in defs)))

    def _qual(self, path, qpath):
        return self._resolve(path, qpath) if path in self.by_path else path

    def key_for_supp(self, sp):
        """Item key of a suppression. A function is keyed by key_for_fn, the SAME function the ratchet uses
        (so cfg alternatives get the same `@cfg(..)` qualification); other items by their path."""
        if sp["inner"]:
            encl = "/".join(self._qual(sp["encl"], sp["encl_q"]))
            return "%s::<module>%s" % (self.fname, "/" + encl if encl else "")
        kind, name, ln, col = sp["follow"]
        if kind == "fn":
            return self.key_for_fn(name, ln, col)
        last = "%s:%s" % (kind, name)
        return "%s::%s" % (self.fname, "/".join(self._qual(sp["encl"], sp["encl_q"]) + (last,)))

    def key_for_fn(self, name, line, col):
        for f in self.scan.fns:
            if f["name"] == name and f["line"] == line and f["col"] == col:
                return "%s::%s" % (self.fname, "/".join(self._resolve(f["path"], f["qpath"])))
        raise ScanError("%s:%d:%d: no `fn %s` definition at that position (macro-generated or otherwise "
                        "unplaceable)" % (self.fname, line, col, name))

    def key_for_closure(self, line, col):
        for c in self.scan.closures:
            if c["line"] == line and c["col"] == col:
                if c["enc"] is None:
                    raise ScanError("%s:%d:%d: a closure outside any fn has no stable enclosing item" %
                                    (self.fname, line, col))
                return "%s::%s/closures:max" % (self.fname, "/".join(self._resolve(c["enc"], c["enc_q"])))
        raise ScanError("%s:%d:%d: no closure `|` token at that position (macro-generated or otherwise "
                        "unplaceable)" % (self.fname, line, col))


# ---- suppression scan (#4706 item 3). The file set is the one rustc READ (cargo dep-info of every workspace
# unit the clippy passes checked: `#[path]`, `include!` and non-`src/` roots included), not a directory guess. --------------------------------------------------------------
# Measured (rustc/clippy 1.95, `-W warnings -W clippy::cognitive_complexity` after `--`): silences the
# lint: allow/expect(clippy::cognitive_complexity), allow(warnings), and the threshold override attribute
# #[clippy::cognitive_complexity = "N"]. Does NOT silence it: allow(clippy::nursery), allow(clippy::complexity),
# allow(clippy::all), allow(clippy::pedantic) (the explicit -W beats a group allow); the self-test's live
# control L2 pins each of these.
SUPPRESSING_LINTS = ("clippy::cognitive_complexity", "warnings")
THRESHOLD_OVERRIDE = "clippy::cognitive_complexity="
SKIP_DIRS = {"target", "node_modules", "fuzz", "test-data", "docs", "dist", "build"}


def _attr_spans(toks):
    """Yield (start_index, attr_tokens) for every `#[..]` / `#![..]` attribute."""
    i, n = 0, len(toks)
    while i < n:
        if toks[i].kind == "p" and toks[i].text == "#":
            j = i + 1
            if j < n and toks[j].text == "!":
                j += 1
            if j < n and toks[j].kind == "p" and toks[j].text == "[":
                depth, k = 0, j
                while k < n:
                    if toks[k].kind == "p" and toks[k].text == "[":
                        depth += 1
                    elif toks[k].kind == "p" and toks[k].text == "]":
                        depth -= 1
                        if depth == 0:
                            break
                    k += 1
                if k >= n:
                    raise ScanError("unterminated attribute at line %d" % toks[i].line)
                yield toks[i].line, toks[j + 1:k]
                i = k
        i += 1


def _path_text(tt):
    return "".join(t.text for t in tt if t.kind in ("id", "p"))


def attr_suppressions(at):
    """Suppressing lints named anywhere inside ONE attribute's tokens (nested cfg_attr at any depth)."""
    found = []
    for idx in range(len(at) - 3):
        if (at[idx].text == "clippy" and at[idx + 1].text == "::" and at[idx + 2].text == "cognitive_complexity"
                and at[idx + 3].text == "="):
            found.append(THRESHOLD_OVERRIDE)  # #[clippy::cognitive_complexity = "N"], also inside cfg_attr
    for idx, t in enumerate(at):
        if t.kind == "id" and t.text in ("allow", "expect") and idx + 1 < len(at) and at[idx + 1].text == "(":
            depth, k = 0, idx + 1
            items, cur = [], []
            while k < len(at):
                x = at[k]
                if x.kind == "p" and x.text == "(":
                    depth += 1
                    if depth > 1:
                        cur.append(x)
                elif x.kind == "p" and x.text == ")":
                    depth -= 1
                    if depth == 0:
                        break
                    cur.append(x)
                elif x.kind == "p" and x.text == "," and depth == 1:
                    items.append(cur)
                    cur = []
                else:
                    cur.append(x)
                k += 1
            items.append(cur)
            for it in items:
                if any(x.kind == "p" and x.text == "=" for x in it):
                    continue  # `reason = "..."`
                p = _path_text(it)
                if p.startswith("::"):
                    p = p[2:]
                if p in SUPPRESSING_LINTS:
                    found.append(p)
    return found


def suppressions_in(src):
    """[(line, token)] for every suppressing attribute in a source text (flat, no identity)."""
    found = []
    for line, at in _attr_spans(lex(src)):
        found.extend((line, tok) for tok in attr_suppressions(at))
    return found


ITEM_KW = {"fn", "mod", "trait", "struct", "enum", "union", "type", "static", "const", "use"}
MODIFIERS = {"async", "unsafe", "extern", "default", "safe"}


def _follow(toks, j):
    """(kind, name, line, col) of the item an OUTER attribute is attached to, starting at token index j."""
    n = len(toks)
    while j < n:
        t = toks[j]
        if t.kind == "p" and t.text == "#" and j + 1 < n and (toks[j + 1].text == "[" or
                                                              (toks[j + 1].text == "!" and j + 2 < n and toks[j + 2].text == "[")):
            j += 2 if toks[j + 1].text == "[" else 3
            depth = 1
            while j < n and depth:
                depth += (toks[j].text == "[" and toks[j].kind == "p") - (toks[j].text == "]" and toks[j].kind == "p")
                j += 1
            continue
        if t.kind == "id" and t.text == "pub":
            j += 1
            if j < n and toks[j].text == "(":
                while j < n and toks[j].text != ")":
                    j += 1
                j += 1
            continue
        if (t.kind == "id" and t.text in MODIFIERS) or t.kind == "str":
            j += 1
            continue
        if t.kind == "id" and t.text == "const" and j + 1 < n and toks[j + 1].text in ("fn",) + tuple(MODIFIERS):
            j += 1
            continue
        break
    if j >= n:
        return ("stmt", "", 0, 0)
    t = toks[j]
    if t.kind == "id" and t.text == "impl":
        hdr = []
        k = j + 1
        while k < n and toks[k].text not in ("{", ";"):
            hdr.append(toks[k])
            k += 1
        return ("impl", _impl_header(hdr), 0, 0)
    if t.kind == "id" and t.text == "macro_rules" and j + 2 < n:
        return ("macro", toks[j + 2].text, 0, 0)
    if t.kind == "id" and t.text in ITEM_KW and j + 1 < n:
        return (t.text, toks[j + 1].text, toks[j + 1].line, toks[j + 1].col)
    return ("stmt", _norm(toks[j:j + 3]), 0, 0)


def load_allowlist(path):
    """`<item-key> <token> <reason...>` per line; reason mandatory. Returns {(key, token): reason}."""
    try:
        text = open(path, encoding="utf-8").read()
    except OSError as e:
        raise ScanError("allowlist unreadable: %s: %s" % (path, e))
    out = {}
    valid = SUPPRESSING_LINTS + (THRESHOLD_OVERRIDE,)
    for n, line in enumerate(text.split("\n"), 1):
        if line.strip() == "" or line.startswith("#"):
            continue
        parts = line.split(None, 2)
        if len(parts) < 3 or not parts[2].strip():
            raise ScanError("allowlist line %d: needs `<item-key> <token> <reason>` with a non-empty reason" % n)
        if "::" not in parts[0]:
            raise ScanError("allowlist line %d: %r is not an item key `<file>::<item path>` (inner attributes: "
                            "`<file>::<module>`)" % (n, parts[0]))
        if parts[1] not in valid:
            raise ScanError("allowlist line %d: token %r is not one of %s" % (n, parts[1], ", ".join(valid)))
        if (parts[0], parts[1]) in out:
            raise ScanError("allowlist line %d: duplicate entry for %s %s" % (n, parts[0], parts[1]))
        out[(parts[0], parts[1])] = parts[2].strip()
    return out


def read_depinfo(path, repo_root):
    """The .rs files under repo_root (outside any `target` dir) that rustc read, from a Makefile-style .d file."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            first = fh.readline()
    except OSError as e:
        raise ScanError("dep-info unreadable: %s: %s" % (path, e))
    if ": " not in first:
        raise ScanError("dep-info %s: first line is not a `target: deps` rule" % path)
    deps = re.split(r"(?<!\\) ", first.split(": ", 1)[1].rstrip("\n"))
    out = []
    for d in deps:
        d = d.replace("\\ ", " ").strip()
        if not d.endswith(".rs"):
            continue
        ab = os.path.normpath(d if os.path.isabs(d) else os.path.join(repo_root, d))
        rel = os.path.relpath(ab, repo_root)
        if rel.startswith("..") or "target" in rel.split(os.sep):
            continue
        out.append(ab)
    return out


def scan_files(root, files, allowlist_path):
    """files: absolute paths of the .rs files the compiler read (dep-info)."""
    allow = load_allowlist(allowlist_path)
    hits = []  # (key, "path:line", token)
    for p in sorted(set(files)):
        rel = os.path.relpath(p, root)
        try:
            with open(p, encoding="utf-8", errors="replace") as fh:
                src = fh.read()
            ident = FileIdentity(rel, src)
            for sp in ident.scan.supps:
                hits.append((ident.key_for_supp(sp), "%s:%d" % (rel, sp["line"]), sp["token"]))
        except (OSError, ScanError) as e:
            raise ScanError("%s: %s" % (rel, e))
    count = {}
    for key, _w, tok in hits:
        count[(key, tok)] = count.get((key, tok), 0) + 1
    # one entry authorizes exactly ONE suppression: two sharing an identity cannot be told apart, so neither is covered
    unlisted = [h for h in hits if (h[0], h[2]) not in allow or count[(h[0], h[2])] > 1]
    used = {(h[0], h[2]) for h in hits}
    stale = sorted(k for k in allow if k not in used)
    return hits, unlisted, stale, allow


def report(hits, unlisted, stale, nfiles):
    for key, where, tok in unlisted:
        print("complexity: SUPPRESSED %s (%s) silences the ratchet via %s (not covered by exactly one allowlist entry)"
              % (key, where, tok))
    for k in stale:
        print("complexity: STALE-ALLOWLIST %s %s matches no suppression (FAIL: remove the entry)" % k)
    print("complexity: SCANNED %d compiled source file(s) (from cargo dep-info) for suppressions" % nfiles)
    print("complexity: %d suppression(s) RECOGNISED, %d allowlisted, %d unlisted, %d stale allowlist entr(ies)"
          % (len(hits), len(hits) - len(unlisted), len(unlisted), len(stale)))


def main(argv):
    """Standalone: suppressions ROOT ALLOWLIST FILE... (FILE = absolute path of a .rs file to scan)."""
    if len(argv) < 4 or argv[1] != "suppressions":
        print("usage: complexity_scan.py suppressions ROOT ALLOWLIST FILE...", file=sys.stderr)
        return 2
    try:
        hits, unlisted, stale, allow = scan_files(argv[2], argv[4:], argv[3])
    except ScanError as e:
        print("complexity: REFUSED cause=suppression-scan detail=%s" % e)
        return 3
    report(hits, unlisted, stale, len(set(argv[4:])))
    return 1 if (unlisted or stale) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
