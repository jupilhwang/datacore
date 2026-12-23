#!/usr/bin/env python3
"""Generate a compilable Rust skeleton from the V sources under src/.

Scope: structure, type declarations, trait definitions, constants and stubbed
functions/methods (todo!()). No behavioral logic is ported yet.
"""

from __future__ import annotations

import ast
import operator
import pathlib
import re
import sys
from dataclasses import dataclass, field

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
OUT = ROOT / "crates" / "datacore" / "src"

RUST_KEYWORDS = {
    "as",
    "async",
    "await",
    "break",
    "const",
    "continue",
    "crate",
    "dyn",
    "else",
    "enum",
    "extern",
    "false",
    "fn",
    "for",
    "if",
    "impl",
    "in",
    "let",
    "loop",
    "match",
    "mod",
    "move",
    "mut",
    "pub",
    "ref",
    "return",
    "self",
    "Self",
    "static",
    "struct",
    "super",
    "trait",
    "true",
    "type",
    "unsafe",
    "use",
    "where",
    "while",
    "abstract",
    "become",
    "box",
    "do",
    "final",
    "macro",
    "override",
    "priv",
    "typeof",
    "unsized",
    "virtual",
    "yield",
    "try",
}


def ident(name: str) -> str:
    if name in RUST_KEYWORDS:
        if name in ("self", "Self", "super", "crate"):
            return name + "_"
        return "r#" + name
    return name


def strip_comments(text: str) -> str:
    out: list[str] = []
    i = 0
    n = len(text)
    quote = None
    while i < n:
        c = text[i]
        if quote:
            out.append(c)
            if c == "\\" and quote != "`":
                if i + 1 < n:
                    out.append(text[i + 1])
                    i += 2
                    continue
            elif c == quote:
                quote = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            quote = c
            out.append(c)
            i += 1
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "/":
            while i < n and text[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and text[i + 1] == "*":
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                if text[i] == "\n":
                    out.append("\n")
                i += 1
            i += 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


def scan_balanced(text: str, open_idx: int, open_ch: str, close_ch: str) -> int:
    """Return index of matching close char, or -1."""
    depth = 0
    i = open_idx
    n = len(text)
    quote = None
    while i < n:
        c = text[i]
        if quote:
            if c == "\\" and quote != "`":
                i += 2
                continue
            if c == quote:
                quote = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            quote = c
            i += 1
            continue
        if c == open_ch:
            depth += 1
        elif c == close_ch:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def delimiters_balanced(text: str) -> bool:
    stack: list[str] = []
    pairs = {")": "(", "]": "[", "}": "{"}
    i = 0
    n = len(text)
    quote = None
    while i < n:
        c = text[i]
        if quote:
            if c == "\\" and quote != "`":
                i += 2
                continue
            if c == quote:
                quote = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            quote = c
        elif c in "([{":
            stack.append(c)
        elif c in ")]}":
            if not stack or stack[-1] != pairs[c]:
                return False
            stack.pop()
        i += 1
    return not stack


def split_top_level(text: str, sep: str = ",") -> list[str]:
    parts: list[str] = []
    depth = 0
    quote = None
    cur: list[str] = []
    i = 0
    while i < len(text):
        c = text[i]
        if quote:
            cur.append(c)
            if c == "\\" and quote != "`":
                if i + 1 < len(text):
                    cur.append(text[i + 1])
                    i += 2
                    continue
            elif c == quote:
                quote = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            quote = c
            cur.append(c)
            i += 1
            continue
        if c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        if c == sep and depth == 0:
            parts.append("".join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    parts.append("".join(cur))
    return parts


@dataclass
class Decl:
    kind: str
    name: str
    text: str
    file: "VFile"
    rust_path: str = ""
    alias_target: str = ""
    alias_kind: str = ""
    is_test: bool = False


@dataclass
class VFile:
    path: pathlib.Path
    rel: str
    stem: str
    pkg: str
    module_name: str
    imports: dict[str, str] = field(default_factory=dict)
    decls: list[Decl] = field(default_factory=list)
    is_test: bool = False

    @property
    def rust_mod_path(self) -> str:
        parts = [ident(p) for p in pathlib.Path(self.rel).with_suffix("").parts]
        return "crate::" + "::".join(parts)


def parse_imports(text: str) -> dict[str, str]:
    imports: dict[str, str] = {}
    for m in re.finditer(r"(?m)^\s*import\s+([\w.]+)(?:\s+as\s+(\w+))?", text):
        full = m.group(1)
        alias = m.group(2) or full.split(".")[-1]
        imports[alias] = full.replace(".", "/")
    return imports


def parse_decls(vf: VFile, cleaned: str) -> list[Decl]:
    lines = cleaned.splitlines()
    decls: list[Decl] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        s = line.strip()
        if not s:
            i += 1
            continue
        if s.startswith("@["):
            i += 1
            continue
        m = re.match(r"^(?:pub\s+)?(struct|enum|interface|fn|type|const)\b", s)
        if not m:
            i += 1
            continue
        kind = m.group(1)
        acc = line
        if kind == "const":
            while True:
                st = acc.rstrip()
                if delimiters_balanced(acc) and not st.endswith(
                    ("+", "-", "*", "/", "|", "&", "<<", ">>", "=")
                ):
                    break
                if i + 1 >= len(lines):
                    break
                i += 1
                acc += "\n" + lines[i]
        elif kind == "type":
            if "= struct" in acc:
                while not delimiters_balanced(acc) and i + 1 < len(lines):
                    i += 1
                    acc += "\n" + lines[i]
        else:
            while True:
                open_idx = acc.find("{")
                if open_idx != -1:
                    close_idx = scan_balanced(acc, open_idx, "{", "}")
                    if close_idx != -1:
                        acc = acc[: close_idx + 1]
                        break
                if i + 1 >= len(lines):
                    break
                i += 1
                acc += "\n" + lines[i]
        name = ""
        if kind == "fn":
            fm = re.match(r"^(?:pub\s+)?fn\s+(?:\([^)]*\)\s+)?(\w+)", s)
            if fm:
                name = fm.group(1)
        elif kind == "const":
            cm = re.match(r"^(?:pub\s+)?const\s+(\w+)", s)
            if cm:
                name = cm.group(1)
        else:
            tm = re.match(r"^(?:pub\s+)?type\s+(\w+)", s)
            if tm:
                name = tm.group(1)
            else:
                tm = re.match(r"^(?:pub\s+)?(?:struct|enum|interface)\s+(\w+)", s)
                if tm:
                    name = tm.group(1)
        decls.append(Decl(kind=kind, name=name, text=acc, file=vf, is_test=vf.is_test))
        i += 1
    return decls


def parse_all_files() -> list[VFile]:
    files: list[VFile] = []
    for path in sorted(SRC.rglob("*.v")):
        rel = str(path.relative_to(SRC))
        rel_posix = rel.replace("\\", "/")
        if rel_posix == "main.v":
            continue
        cleaned = strip_comments(path.read_text(errors="ignore"))
        mod_m = re.search(r"(?m)^\s*module\s+(\w+)", cleaned)
        module_name = mod_m.group(1) if mod_m else path.stem
        parent = str(pathlib.Path(rel).parent)
        pkg = "" if parent == "." else parent.replace("\\", "/")
        stem = pathlib.Path(rel).stem
        vf = VFile(
            path=path,
            rel=rel_posix,
            stem=stem,
            pkg=pkg,
            module_name=module_name,
            imports=parse_imports(cleaned),
            is_test=stem.endswith("_test"),
        )
        vf.decls = parse_decls(vf, cleaned)
        files.append(vf)
    return files


BUILTIN_TYPES = {
    # V 0.5.3: int/uint are pointer-sized (64-bit on 64-bit targets).
    "string": "String",
    "int": "isize",
    "uint": "usize",
    "bool": "bool",
    "i8": "i8",
    "i16": "i16",
    "i32": "i32",
    "i64": "i64",
    "u8": "u8",
    "u16": "u16",
    "u32": "u32",
    "u64": "u64",
    "usize": "usize",
    "isize": "isize",
    "f32": "f32",
    "f64": "f64",
    "rune": "char",
    "byte": "u8",
    "void": "()",
    "any": "serde_json::Value",
    "IError": "Box<dyn std::error::Error + Send + Sync>",
}

STD_QUALIFIED = {
    "time.Time": "i64",
    "time.Duration": "i64",
    "time.Month": "i32",
    "time.Weekday": "i32",
    "time.Location": "String",
    "net.TcpConn": "std::net::TcpStream",
    "net.TcpListener": "std::net::TcpListener",
    "net.UdpConn": "std::net::UdpSocket",
    "net.Addr": "String",
    "net.Socket": "std::net::TcpStream",
    "net.Port": "u16",
    "os.File": "std::fs::File",
    "os.FileMode": "u32",
    "os.Signal": "i32",
    "sync.Mutex": "std::sync::Mutex<()>",
    "sync.RwMutex": "std::sync::RwLock<()>",
    "sync.WaitGroup": "serde_json::Value",
    "http.Method": "String",
    "http.Header": "std::collections::HashMap<String, String>",
    "json2.Any": "serde_json::Value",
    "json.Any": "serde_json::Value",
    "toml.Any": "serde_json::Value",
}


class Registry:
    def __init__(self, files: list[VFile]):
        self.files = files
        self.pkg_types: dict[str, dict[str, Decl]] = {}
        self.file_types: dict[str, dict[str, Decl]] = {}
        self.global_types: dict[str, list[Decl]] = {}
        self.duplicates: list[str] = []
        self._build()

    def _build(self) -> None:
        for vf in self.files:
            for d in vf.decls:
                if not d.name:
                    continue
                if d.kind in ("struct", "enum", "interface"):
                    d.alias_kind = d.kind
                elif d.kind == "type":
                    target = re.sub(
                        r"^(?:pub\s+)?type\s+\w+\s*=\s*", "", d.text.strip(), flags=re.S
                    ).strip()
                    d.alias_target = target
                    if target.startswith("struct"):
                        d.alias_kind = "struct"
                    elif "|" in target and not target.startswith("fn"):
                        d.alias_kind = "enum"
                    elif target.startswith("fn"):
                        d.alias_kind = "alias_boxed"
                    else:
                        d.alias_kind = "alias"
                else:
                    continue
                if vf.pkg == "":
                    d.rust_path = f"crate::{ident(vf.stem)}::{d.name}"
                elif vf.is_test:
                    d.rust_path = f"{vf.rust_mod_path}::{d.name}"
                else:
                    d.rust_path = f"crate::{ident_path(vf.pkg)}::{d.name}"
                self.file_types.setdefault(vf.rel, {})[d.name] = d
                if not vf.is_test:
                    pkg_map = self.pkg_types.setdefault(vf.pkg, {})
                    if d.name in pkg_map:
                        self.duplicates.append(
                            f"{vf.pkg}:{d.name} ({vf.rel} vs {pkg_map[d.name].file.rel})"
                        )
                    else:
                        pkg_map[d.name] = d
                    self.global_types.setdefault(d.name, []).append(d)

    def resolve_alias(self, d: Decl, seen: set[str] | None = None) -> tuple[str, str]:
        """Return (kind, rust_path) for a type alias target."""
        seen = seen or set()
        if d.rust_path in seen:
            return ("alias_boxed", d.rust_path)
        seen.add(d.rust_path)
        target = d.alias_target.strip()
        if target.startswith("struct") or target.startswith("fn") or ("|" in target):
            return (d.alias_kind, d.rust_path)
        mapper = Mapper(self, d.file)
        info = mapper.classify_named(target, local_override=None)
        if info is None:
            return ("alias_boxed", d.rust_path)
        path, kind, target_decl = info
        if kind == "alias" and target_decl is not None:
            k, _ = self.resolve_alias(target_decl, seen)
            if k == "interface":
                return ("alias_boxed", d.rust_path)
            if k == "alias_boxed":
                return ("alias_boxed", d.rust_path)
            return (k, d.rust_path)
        if kind == "interface":
            return ("alias_boxed", d.rust_path)
        return (kind, d.rust_path)


def ident_path(pkg: str) -> str:
    return "::".join(ident(p) for p in pkg.split("/"))


class Mapper:
    def __init__(self, reg: Registry, vf: VFile):
        self.reg = reg
        self.vf = vf
        self.local_names = {
            d.name: d
            for d in vf.decls
            if d.name and d.kind in ("struct", "enum", "interface", "type")
        }

    def _lookup_in_pkg(self, pkg: str, name: str) -> Decl | None:
        return self.reg.pkg_types.get(pkg, {}).get(name)

    def classify_named(
        self, raw: str, local_override: bool | None = True
    ) -> tuple[str, str, Decl | None] | None:
        """Resolve a bare or qualified type name to (rust_path, kind, decl)."""
        raw = raw.strip()
        if not raw:
            return None
        # Qualified name
        if "." in raw:
            if raw in STD_QUALIFIED:
                return (STD_QUALIFIED[raw], "primitive", None)
            parts = raw.split(".")
            # try longest package alias/prefix
            for split in range(len(parts) - 1, 0, -1):
                prefix = ".".join(parts[:split])
                rest = ".".join(parts[split:])
                pkg = None
                if prefix in self.vf.imports:
                    pkg = self.vf.imports[prefix]
                else:
                    # direct package path (e.g. service.port.StoragePort)
                    cand = prefix.replace(".", "/")
                    if cand in self.reg.pkg_types:
                        pkg = cand
                    else:
                        # match tail of a package path
                        matches = [
                            p
                            for p in self.reg.pkg_types
                            if p.endswith("/" + cand) or p == cand
                        ]
                        if len(matches) == 1:
                            pkg = matches[0]
                if pkg is not None:
                    d = self._lookup_in_pkg(pkg, rest)
                    if d is not None:
                        return (d.rust_path, self._decl_kind(d), d)
            return None
        if raw in self.local_names and local_override is not False:
            d = self.local_names[raw]
            if d.rust_path and self.vf.is_test:
                # types in the same test file are local to that module
                return (d.name, self._decl_kind(d), d)
            if d.rust_path and not self.vf.is_test and d.file is self.vf:
                return (d.name, self._decl_kind(d), d)
            return (d.rust_path or d.name, self._decl_kind(d), d)
        if raw in BUILTIN_TYPES:
            return (BUILTIN_TYPES[raw], "primitive", None)
        # current package
        if self.vf.pkg:
            d = self._lookup_in_pkg(self.vf.pkg, raw)
            if d is not None:
                return (d.rust_path, self._decl_kind(d), d)
        # imports
        for alias, pkg in self.vf.imports.items():
            d = self._lookup_in_pkg(pkg, raw)
            if d is not None:
                return (d.rust_path, self._decl_kind(d), d)
        # global unique
        cands = self.reg.global_types.get(raw, [])
        if len(cands) == 1:
            d = cands[0]
            return (d.rust_path, self._decl_kind(d), d)
        if len(cands) > 1:
            # deterministic fallback: same top-level layer first
            layer = self.vf.pkg.split("/")[0] if self.vf.pkg else ""
            same = [
                d
                for d in cands
                if (d.file.pkg.split("/")[0] if d.file.pkg else "") == layer
            ]
            if len(same) == 1:
                d = same[0]
                return (d.rust_path, self._decl_kind(d), d)
            return None
        return None

    def _decl_kind(self, d: Decl) -> str:
        if d.kind in ("struct", "enum", "interface"):
            return d.kind
        if d.kind == "type":
            if d.alias_kind in ("struct", "enum", "alias_boxed"):
                return d.alias_kind if d.alias_kind != "alias_boxed" else "alias_boxed"
            kind, _ = self.reg.resolve_alias(d)
            return kind
        return "other"

    def map_type(self, raw: str) -> str:
        raw = raw.strip()
        if not raw:
            return "()"
        # strip trailing tokens occasionally produced by signatures
        if raw == "?":
            return "Option<()>"
        if raw == "!":
            return "Result<(), String>"
        if raw.startswith("!?"):
            inner = self.map_type(raw[2:])
            return f"Result<{inner}, String>"
        if raw.startswith("!"):
            inner = self.map_type(raw[1:])
            return f"Result<{inner}, String>"
        if raw.startswith("?"):
            rest = raw[1:].strip()
            if not rest:
                return "Option<()>"
            return f"Option<{self.map_type(rest)}>"
        if raw.startswith("&"):
            rest = raw[1:].strip()
            if rest.startswith("mut "):
                rest = rest[4:].strip()
            info = self.classify_named(rest)
            if info is not None:
                path, kind, _ = info
                if kind in ("struct", "enum"):
                    return f"Box<{path}>"
                if kind == "interface":
                    return f"Box<dyn {path}>"
                if kind == "alias_boxed":
                    return path
                return path
            return self.map_type(rest)
        if raw.startswith("mut "):
            return self.map_type(raw[4:])
        if raw.startswith("shared "):
            inner = self.map_type(raw[7:])
            return f"std::sync::Arc<std::sync::Mutex<{inner}>>"
        if raw.startswith("[]"):
            return f"Vec<{self.map_type(raw[2:])}>"
        if raw.startswith("map["):
            close = scan_balanced(raw, 3, "[", "]")
            if close != -1:
                key = raw[4:close]
                val = raw[close + 1 :]
                return f"std::collections::HashMap<{self.map_type(key)}, {self.map_type(val)}>"
        if raw.startswith("chan "):
            return f"std::sync::mpsc::Sender<{self.map_type(raw[5:])}>"
        if raw.startswith("fn"):
            return self._map_fn_type(raw)
        if raw.startswith("("):
            close = scan_balanced(raw, 0, "(", ")")
            if close != -1 and raw[close + 1 :].strip() == "":
                inner = raw[1:close].strip()
                if not inner:
                    return "()"
                parts = [p.strip() for p in split_top_level(inner, ",") if p.strip()]
                if len(parts) == 1:
                    return self.map_type(parts[0])
                return "(" + ", ".join(self.map_type(p) for p in parts) + ")"
        if "|" in raw:
            return "serde_json::Value"
        if raw.startswith("..."):
            return f"Vec<{self.map_type(raw[3:])}>"
        # generic application Name[Args]
        if "[" in raw and raw.endswith("]"):
            idx = raw.find("[")
            base = raw[:idx].strip()
            args = raw[idx + 1 : -1]
            info = self.classify_named(base)
            if info is not None:
                path, kind, _ = info
                mapped_args = ", ".join(
                    self.map_type(a) for a in split_top_level(args, ",") if a.strip()
                )
                if kind == "interface":
                    return f"Box<dyn {path}>"
                return f"{path}<{mapped_args}>"
            return "serde_json::Value"
        info = self.classify_named(raw)
        if info is not None:
            path, kind, _ = info
            if kind == "interface":
                return f"Box<dyn {path}>"
            return path
        return "serde_json::Value"

    def _map_fn_type(self, raw: str) -> str:
        rest = raw[2:].strip()
        if not rest.startswith("("):
            return "Box<dyn Fn()>"
        close = scan_balanced(rest, 0, "(", ")")
        if close == -1:
            return "Box<dyn Fn()>"
        params_s = rest[1:close]
        ret_s = rest[close + 1 :].strip()
        params = []
        for p in split_top_level(params_s, ","):
            p = p.strip()
            if not p:
                continue
            m = re.match(r"^(?:mut\s+)?(\w+)\s+(.+)$", p, re.S)
            if m:
                typ = m.group(2).strip()
            else:
                typ = p
            params.append(self.map_type(typ))
        ret = self.map_type(ret_s) if ret_s else "()"
        if ret == "()":
            return f"Box<dyn Fn({', '.join(params)})>"
        return f"Box<dyn Fn({', '.join(params)}) -> {ret}>"

    def parse_params(self, s: str) -> list[tuple[str, str, bool]]:
        out: list[tuple[str, str, bool]] = []
        idx = 0
        for part in split_top_level(s, ","):
            part = part.strip()
            if not part:
                continue
            if part.startswith("mut "):
                part = part[4:].strip()
            m = re.match(r"^([A-Za-z_]\w*)\s+(.+)$", part, re.S)
            if m:
                name, typ = m.group(1), m.group(2).strip()
            else:
                name, typ = f"arg{idx}", part
            variadic = False
            if typ.startswith("..."):
                variadic = True
                typ = typ[3:].strip()
            out.append((ident(name), self.map_type(typ), variadic))
            idx += 1
        return out

    def parse_return(self, raw: str) -> str:
        raw = raw.strip()
        if not raw:
            return "()"
        return self.map_type(raw)


def parse_struct_fields(body: str) -> list[tuple[str, str]]:
    fields: list[tuple[str, str]] = []
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        line = re.sub(r"@\[[^\]]*\]", "", line).strip()
        if not line:
            continue
        if re.match(r"^[\w\s]+:$", line):
            continue
        if line.startswith("//"):
            continue
        # strip default value at top level
        eq = -1
        depth = 0
        quote = None
        for i, c in enumerate(line):
            if quote:
                if c == quote:
                    quote = None
                continue
            if c in ("'", '"', "`"):
                quote = c
            elif c in "([{":
                depth += 1
            elif c in ")]}":
                depth -= 1
            elif c == "=" and depth == 0:
                eq = i
                break
        left = line[:eq].strip() if eq != -1 else line
        parts = left.split(None, 1)
        if len(parts) < 2:
            # embedded field or stray token
            continue
        name = parts[0].strip()
        typ = parts[1].strip()
        if not re.match(r"^[A-Za-z_]\w*$", name):
            continue
        if typ.endswith(","):
            typ = typ[:-1].strip()
        fields.append((ident(name), typ))
    return fields


def emit_struct(name: str, body: str, mapper: Mapper) -> str:
    fields = parse_struct_fields(body)
    lines = [f"pub struct {name} {{"]
    for fname, ftype in fields:
        lines.append(f"    pub {fname}: {mapper.map_type(ftype)},")
    lines.append("}")
    return "\n".join(lines)


def emit_enum(name: str, body: str) -> str:
    variants: list[tuple[str, str | None]] = []
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line or re.match(r"^[\w\s]+:$", line):
            continue
        line = re.sub(r"@\[[^\]]*\]", "", line).strip()
        m = re.match(r"^([A-Za-z_]\w*)\s*(?:=\s*(.+))?$", line)
        if not m:
            continue
        variants.append((m.group(1), m.group(2).strip() if m.group(2) else None))
    all_int = all(
        v is not None and re.match(r"^-?(?:0x[0-9a-fA-F_]+|\d[\d_]*)$", v)
        for _, v in variants
    )
    vals = []
    if all_int:
        for _, v in variants:
            vals.append(int(v.replace("_", ""), 0))
        if len(set(vals)) != len(vals):
            all_int = False
    lines = [f"pub enum {name} {{"]
    for idx, (vname, vval) in enumerate(variants):
        if all_int:
            lines.append(f"    {ident(vname)} = {vals[idx]},")
        else:
            lines.append(f"    {ident(vname)},")
    lines.append("}")
    return "\n".join(lines)


def parse_interface_body(body: str) -> tuple[list[str], list[str]]:
    supertraits: list[str] = []
    methods: list[str] = []
    buf = ""
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        line = re.sub(r"@\[[^\]]*\]", "", line).strip()
        if not line or re.match(r"^[\w\s]+:$", line):
            continue
        if "(" not in line and not buf:
            supertraits.append(line)
            continue
        buf = (buf + " " + line).strip() if buf else line
        if "(" in buf:
            open_idx = buf.find("(")
            close_idx = scan_balanced(buf, open_idx, "(", ")")
            if close_idx != -1:
                methods.append(buf)
                buf = ""
    if buf:
        methods.append(buf)
    return supertraits, methods


def parse_method_sig(sig: str) -> tuple[str, str, str] | None:
    m = re.match(r"^([A-Za-z_]\w*)\s*\((.*)\)\s*(.*)$", sig.strip(), re.S)
    if not m:
        return None
    return m.group(1), m.group(2), m.group(3).strip()


def emit_interface(name: str, body: str, mapper: Mapper) -> str:
    supertraits_raw, method_sigs = parse_interface_body(body)
    supers: list[str] = []
    for st in supertraits_raw:
        st = st.strip()
        info = mapper.classify_named(st)
        if info is not None:
            path, kind, _ = info
            if kind == "interface":
                supers.append(path)
    header = f"pub trait {name}"
    if supers:
        header += ": " + " + ".join(supers)
    lines = [header + " {"]
    for sig in method_sigs:
        parsed = parse_method_sig(sig)
        if not parsed:
            continue
        mname, params_s, ret_s = parsed
        params = mapper.parse_params(params_s)
        plist = ["&mut self"]
        for pname, ptype, variadic in params:
            if variadic:
                plist.append(f"{pname}: Vec<{ptype}>")
            else:
                plist.append(f"{pname}: {ptype}")
        ret = mapper.parse_return(ret_s)
        ret_str = "" if ret == "()" else f" -> {ret}"
        lines.append(
            f"    fn {ident(mname)}({', '.join(plist)}){ret_str} where Self: Sized;"
        )
    lines.append("}")
    return "\n".join(lines)


def parse_fn_decl(text: str) -> dict | None:
    # signature = text before first top-level '{'
    open_brace = -1
    quote = None
    i = 0
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\" and quote != "`":
                i += 2
                continue
            if c == quote:
                quote = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            quote = c
            i += 1
            continue
        if c == "{":
            open_brace = i
            break
        i += 1
    sig = text[:open_brace] if open_brace != -1 else text
    sig = sig.strip()
    m = re.match(r"^(?:pub\s+)?fn\s+(.*)$", sig, re.S)
    if not m:
        return None
    rest = m.group(1).strip()
    recv = None
    if rest.startswith("("):
        close = scan_balanced(rest, 0, "(", ")")
        if close == -1:
            return None
        recv = rest[1:close].strip()
        rest = rest[close + 1 :].strip()
    nm = re.match(r"^([A-Za-z_]\w*)", rest)
    if not nm:
        return None
    name = nm.group(1)
    rest = rest[nm.end() :].strip()
    generics = ""
    if rest.startswith("["):
        close = scan_balanced(rest, 0, "[", "]")
        if close != -1:
            generics = rest[1:close].strip()
            rest = rest[close + 1 :].strip()
    if not rest.startswith("("):
        return None
    close = scan_balanced(rest, 0, "(", ")")
    if close == -1:
        return None
    params_s = rest[1:close]
    ret_s = rest[close + 1 :].strip()
    return {
        "name": name,
        "recv": recv,
        "generics": generics,
        "params": params_s,
        "ret": ret_s,
    }


def parse_receiver(recv: str) -> tuple[bool, str]:
    recv = recv.strip()
    is_mut = False
    if recv.startswith("mut "):
        is_mut = True
        recv = recv[4:].strip()
    parts = recv.split(None, 1)
    if len(parts) == 2:
        rtype = parts[1].strip()
    else:
        rtype = parts[0].strip()
    return is_mut, rtype


def emit_const(decl: Decl, mapper: Mapper) -> str | None:
    text = decl.text.strip()
    m = re.match(r"^(?:pub\s+)?const\s+(\w+)\s*(.*)$", text, re.S)
    if not m:
        return None
    name = m.group(1)
    rest = m.group(2).strip()
    eq = -1
    depth = 0
    quote = None
    for i, c in enumerate(rest):
        if quote:
            if c == quote:
                quote = None
            continue
        if c in ("'", '"', "`"):
            quote = c
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        elif c == "=" and depth == 0:
            eq = i
            break
    if eq == -1:
        return None
    lhs = rest[:eq].strip()
    rhs = rest[eq + 1 :].strip()
    explicit_type = lhs if lhs else None
    val = eval_const(rhs)
    if val is None:
        # Unsupported V const (holder pointers, struct literals, etc.)
        return f'pub const {name}: &\'static str = "";'
    kind, pyval, rust_lit = val
    if explicit_type:
        rtype = mapper.map_type(explicit_type)
    else:
        rtype = {
            "str": "&'static str",
            "int": "i64",
            "uint": "u64",
            "float": "f64",
            "bool": "bool",
            "bytes": "&'static [u8]",
            "list": "&'static [i64]",
        }.get(kind, "i64")
    # adapt literal to explicit type
    if explicit_type:
        if rtype in (
            "u8",
            "u16",
            "u32",
            "u64",
            "usize",
            "i8",
            "i16",
            "i32",
            "i64",
            "isize",
        ):
            if kind in ("int", "uint"):
                rust_lit = str(pyval if rtype.startswith("u") else pyval)
                if rtype.startswith("u") and pyval < 0:
                    bits = {"u8": 8, "u16": 16, "u32": 32, "u64": 64, "usize": 64}.get(
                        rtype, 64
                    )
                    rust_lit = str(pyval % (1 << bits))
        elif rtype == "f64" or rtype == "f32":
            if kind in ("int", "uint"):
                rust_lit = str(float(pyval))
        elif rtype == "&'static str" or rtype == "String":
            if kind != "str":
                return f"pub const {name}: {rtype} = Default::default();"
    return f"pub const {name}: {rtype} = {rust_lit};"


def v_string_to_rust(s: str) -> str | None:
    """Convert a V single-quoted string literal to a Rust double-quoted literal."""
    s = s.strip()
    raw = False
    if s.startswith("r'") or s.startswith('r"'):
        raw = True
        quote = s[1]
        s = s[1:]
    else:
        quote = s[0]
        if quote not in ("'", '"'):
            return None
    if len(s) < 2 or s[-1] != quote:
        return None
    inner = s[1:-1]
    if "${" in inner:
        return None
    out = ['"']
    i = 0
    while i < len(inner):
        c = inner[i]
        if c == "\\" and not raw and i + 1 < len(inner):
            nxt = inner[i + 1]
            mapping = {
                "n": "\\n",
                "t": "\\t",
                "r": "\\r",
                "\\": "\\\\",
                "'": "'",
                '"': '\\"',
                "0": "\\0",
            }
            out.append(mapping.get(nxt, nxt))
            i += 2
            continue
        if c == '"':
            out.append('\\"')
        elif c == "\n":
            out.append("\\n")
        else:
            out.append(c)
        i += 1
    out.append('"')
    return "".join(out)


def eval_const(expr: str) -> tuple[str, object, str] | None:
    expr = expr.strip()
    if not expr:
        return None
    # .bytes() suffix on string
    if expr.endswith(".bytes()"):
        inner = expr[: -len(".bytes()")].strip()
        rs = v_string_to_rust(inner)
        if rs:
            return ("bytes", None, f"{rs}.as_bytes()")
        return None
    # string literal
    if expr.startswith("'") or expr.startswith('"') or expr.startswith("r'"):
        rs = v_string_to_rust(expr)
        if rs:
            return ("str", rs[1:-1], rs)
        return None
    # array literal [...]
    if expr.startswith("["):
        close = scan_balanced(expr, 0, "[", "]")
        if close != -1:
            inner = expr[1:close].strip()
            if inner.endswith("!"):
                inner = inner[:-1].strip()
            if not inner:
                return ("bytes", b"", "&[]")
            items = [p.strip() for p in split_top_level(inner, ",") if p.strip()]
            vals = []
            is_bytes = True
            for it in items:
                v = eval_const(it)
                if v is None:
                    return None
                k, pv, rl = v
                if k in ("int", "uint"):
                    vals.append(int(pv))
                elif k == "bytes":
                    return None
                else:
                    is_bytes = False
            if not vals and not is_bytes:
                return None
            if is_bytes and vals and all(0 <= v <= 255 for v in vals):
                return (
                    "bytes",
                    bytes(vals),
                    "&[" + ", ".join(str(v) for v in vals) + "]",
                )
            return ("list", vals, "&[" + ", ".join(str(v) for v in vals) + "]")
    # bool
    if expr in ("true", "false"):
        return ("bool", expr == "true", expr)
    # strip V numeric casts u8(...), i64(...), etc.
    cast_m = re.match(
        r"^(u8|u16|u32|u64|i8|i16|i32|i64|usize|isize|f32|f64)\((.*)\)$", expr, re.S
    )
    if cast_m:
        inner = eval_const(cast_m.group(2))
        if inner is None:
            return None
        ctype = cast_m.group(1)
        if inner[0] in ("int", "uint", "float"):
            pv = inner[1]
            if ctype.startswith("f"):
                pv = float(pv)
            else:
                pv = int(pv)
            return (inner[0], pv, str(pv))
        return inner
    # numeric arithmetic with time constants
    replaced = expr
    for name, value in {
        "time.nanosecond": 1,
        "time.microsecond": 1_000,
        "time.millisecond": 1_000_000,
        "time.second": 1_000_000_000,
        "time.minute": 60_000_000_000,
        "time.hour": 3_600_000_000_000,
    }.items():
        replaced = replaced.replace(name, str(value))
    if re.match(r"^[\d\s_+\-*/%()<>&|^.eExXa-fA-F]+$", replaced):
        try:
            node = ast.parse(replaced, mode="eval")
            val = eval_ast(node.body)
            if isinstance(val, bool):
                return ("bool", val, "true" if val else "false")
            if isinstance(val, int):
                kind = "int" if val >= 0 else "int"
                if val < 0:
                    return ("int", val, f"({val})")
                return (kind, val, str(val))
            if isinstance(val, float):
                return ("float", val, repr(val))
        except Exception:
            return None
    return None


def eval_ast(node) -> object:
    binops = {
        ast.Add: operator.add,
        ast.Sub: operator.sub,
        ast.Mult: operator.mul,
        ast.Div: operator.floordiv,
        ast.Mod: operator.mod,
        ast.LShift: operator.lshift,
        ast.RShift: operator.rshift,
        ast.BitOr: operator.or_,
        ast.BitAnd: operator.and_,
        ast.BitXor: operator.xor,
        ast.Pow: operator.pow,
    }
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.UnaryOp):
        val = eval_ast(node.operand)
        if isinstance(node.op, ast.USub):
            return -val
        if isinstance(node.op, ast.UAdd):
            return val
        if isinstance(node.op, ast.Invert):
            return ~val
    if isinstance(node, ast.BinOp) and type(node.op) in binops:
        return binops[type(node.op)](eval_ast(node.left), eval_ast(node.right))
    raise ValueError("unsupported expression")


def emit_type_alias(decl: Decl, mapper: Mapper) -> str:
    name = decl.name
    target = decl.alias_target.strip()
    if target.startswith("struct"):
        open_idx = target.find("{")
        close_idx = scan_balanced(target, open_idx, "{", "}")
        body = target[open_idx + 1 : close_idx]
        return emit_struct(name, body, mapper)
    if target.startswith("fn"):
        mapped = mapper.map_type(target)
        return f"pub type {name} = {mapped};"
    if "|" in target:
        members = [m.strip() for m in split_top_level(target, "|") if m.strip()]
        used: set[str] = set()
        variants: list[tuple[str, str]] = []
        for member in members:
            last = member.strip()
            last = re.sub(r"^(?:\[\])+", "", last)
            if "." in last:
                last = last.split(".")[-1]
            if last == "string":
                vname = "String"
            elif last == "bool":
                vname = "Bool"
            elif last == "i64":
                vname = "I64"
            elif last == "f64":
                vname = "F64"
            elif last == "string" or last == "string":
                vname = "String"
            else:
                vname = re.sub(r"[^A-Za-z0-9]", "", last).capitalize() or "Value"
            base = vname
            k = 2
            while vname in used:
                vname = f"{base}{k}"
                k += 1
            used.add(vname)
            variants.append((vname, mapper.map_type(member)))
        lines = [f"pub enum {name} {{"]
        for vname, vtype in variants:
            lines.append(f"    {vname}({vtype}),")
        lines.append("}")
        return "\n".join(lines)
    mapped = mapper.map_type(target)
    return f"pub type {name} = {mapped};"


def generate_file(vf: VFile, reg: Registry) -> tuple[str, dict]:
    mapper = Mapper(reg, vf)
    out: list[str] = []
    out.append(f"// @generated from src/{vf.rel} by scripts/v_to_rust_skeleton.py")
    out.append(
        "// Rust skeleton port: signatures and types mirror the V source; logic is stubbed."
    )
    out.append("")
    stats = {
        "structs": 0,
        "enums": 0,
        "traits": 0,
        "aliases": 0,
        "consts": 0,
        "fns": 0,
        "skipped": 0,
    }
    impl_blocks: dict[str, list[str]] = {}
    top_items: list[str] = []
    for decl in vf.decls:
        if decl.kind == "struct":
            text = decl.text
            open_idx = text.find("{")
            close_idx = scan_balanced(text, open_idx, "{", "}")
            body = text[open_idx + 1 : close_idx]
            top_items.append(emit_struct(decl.name, body, mapper))
            stats["structs"] += 1
        elif decl.kind == "enum":
            text = decl.text
            open_idx = text.find("{")
            close_idx = scan_balanced(text, open_idx, "{", "}")
            body = text[open_idx + 1 : close_idx]
            top_items.append(emit_enum(decl.name, body))
            stats["enums"] += 1
        elif decl.kind == "interface":
            text = decl.text
            open_idx = text.find("{")
            close_idx = scan_balanced(text, open_idx, "{", "}")
            body = text[open_idx + 1 : close_idx]
            top_items.append(emit_interface(decl.name, body, mapper))
            stats["traits"] += 1
        elif decl.kind == "type":
            top_items.append(emit_type_alias(decl, mapper))
            stats["aliases"] += 1
        elif decl.kind == "const":
            c = emit_const(decl, mapper)
            if c:
                top_items.append(c)
                stats["consts"] += 1
            else:
                stats["skipped"] += 1
        elif decl.kind == "fn":
            parsed = parse_fn_decl(decl.text)
            if not parsed:
                stats["skipped"] += 1
                continue
            params = mapper.parse_params(parsed["params"])
            plist = []
            for pname, ptype, variadic in params:
                if variadic:
                    plist.append(f"{pname}: Vec<{ptype}>")
                else:
                    plist.append(f"{pname}: {ptype}")
            ret = mapper.parse_return(parsed["ret"])
            ret_str = "" if ret == "()" else f" -> {ret}"
            generics = ""
            if parsed["generics"]:
                generics = (
                    "<"
                    + ", ".join(
                        ident(g.strip())
                        for g in parsed["generics"].split(",")
                        if g.strip()
                    )
                    + ">"
                )
            fn_name = ident(parsed["name"])
            if parsed["recv"] is not None:
                is_mut, rtype = parse_receiver(parsed["recv"])
                rtype_clean = rtype.strip().lstrip("&").lstrip("?").strip()
                info = mapper.classify_named(rtype_clean)
                if info is None:
                    stats["skipped"] += 1
                    continue
                target_path, kind, decl_info = info
                if kind in ("interface", "primitive", "alias_boxed", "other"):
                    stats["skipped"] += 1
                    continue
                if kind == "alias" and decl_info is not None:
                    k, alias_path = reg.resolve_alias(decl_info)
                    if k not in ("struct", "enum"):
                        stats["skipped"] += 1
                        continue
                    target_path = alias_path
                self_arg = "&mut self" if is_mut else "&self"
                sig = f"pub fn {fn_name}{generics}({', '.join([self_arg] + plist)}){ret_str} {{ todo!() }}"
                impl_blocks.setdefault(target_path, []).append(sig)
            else:
                sig = f"pub fn {fn_name}{generics}({', '.join(plist)}){ret_str} {{ todo!() }}"
                attrs = ""
                if vf.is_test and parsed["name"].startswith("test_"):
                    attrs = '#[test]\n#[ignore = "V test pending Rust port"]\n'
                top_items.append(attrs + sig)
            stats["fns"] += 1
    for path, fns in impl_blocks.items():
        out.append(f"impl {path} {{")
        for f in fns:
            out.append(f"    {f}")
        out.append("}")
        out.append("")
    for item in top_items:
        out.append(item)
        out.append("")
    return "\n".join(out), stats


def generate_mod_files(files: list[VFile]) -> None:
    dirs: dict[pathlib.Path, list[VFile]] = {}
    for vf in files:
        parent = pathlib.Path(vf.rel).parent
        dirs.setdefault(parent, []).append(vf)
    all_dirs: set[pathlib.Path] = set()
    for d in dirs:
        p = d
        while str(p) != ".":
            all_dirs.add(p)
            p = p.parent
    for d in sorted(all_dirs):
        entries = []
        child_dirs = sorted({c for c in all_dirs if c.parent == d})
        for c in child_dirs:
            entries.append(f"pub mod {ident(c.name)};")
        direct = dirs.get(d, [])
        direct.sort(key=lambda f: f.stem)
        for vf in direct:
            modname = ident(vf.stem)
            if vf.is_test:
                entries.append(f"#[cfg(test)]\nmod {modname};")
            else:
                entries.append(f"pub mod {modname};\npub use {modname}::*;")
        out_path = OUT / d / "mod.rs"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            "// @generated by scripts/v_to_rust_skeleton.py\n"
            + "\n".join(entries)
            + "\n"
        )


def main() -> int:
    files = parse_all_files()
    reg = Registry(files)
    if reg.duplicates:
        print("Package duplicate type names:", file=sys.stderr)
        for d in reg.duplicates:
            print("  ", d, file=sys.stderr)
    if OUT.exists():
        for p in OUT.rglob("*.rs"):
            p.unlink()
    OUT.mkdir(parents=True, exist_ok=True)
    totals = {
        "structs": 0,
        "enums": 0,
        "traits": 0,
        "aliases": 0,
        "consts": 0,
        "fns": 0,
        "skipped": 0,
    }
    for vf in files:
        code, stats = generate_file(vf, reg)
        for k in totals:
            totals[k] += stats.get(k, 0)
        out_path = OUT / pathlib.Path(vf.rel).with_suffix(".rs")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(code)
    generate_mod_files(files)
    # crate root
    root_mods = sorted(
        vf.stem for vf in files if pathlib.Path(vf.rel).parent == pathlib.Path(".")
    )
    lib_lines = [
        "// @generated by scripts/v_to_rust_skeleton.py",
        "// DataCore Rust skeleton. Logic is stubbed with todo!() until parity is reached.",
        "#![allow(dead_code, unused_variables, unused_imports, unused_mut, non_snake_case, non_camel_case_types, non_upper_case_globals, unreachable_code, unused_parens, clippy::all)]",
        "",
        "pub mod common;",
        "pub mod config;",
        "pub mod domain;",
        "pub mod service;",
        "pub mod infra;",
        "pub mod interface;",
    ]
    for m in root_mods:
        lib_lines.append(f"pub mod {ident(m)};")
    (OUT / "lib.rs").write_text("\n".join(lib_lines) + "\n")
    (OUT / "main.rs").write_text(
        """// DataCore Rust skeleton entry point.
// The broker logic is ported incrementally; see docs/plan.md.
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("help") | Some("-h") | Some("--help") => {
            println!("DataCore {} (Rust skeleton)", env!("CARGO_PKG_VERSION"));
            println!("Usage: datacore <broker|topic|produce|consume|group|acl|cluster|offset|health|version>");
            ExitCode::SUCCESS
        }
        Some("version") | Some("-v") | Some("--version") => {
            println!("DataCore {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some(cmd) => {
            eprintln!("Command '{}' is not implemented in the Rust skeleton yet", cmd);
            ExitCode::from(1)
        }
    }
}
"""
    )
    print("Generated Rust skeleton:")
    for k, v in totals.items():
        print(f"  {k}: {v}")
    print(f"  files: {len(files)} (+ main.rs, lib.rs, mod.rs)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
