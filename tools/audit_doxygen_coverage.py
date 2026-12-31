#!/usr/bin/env python3
"""
Doxygen documentation audit for the loopy headers. Runs locally and in CI.

Every function declared or defined inline in src/loopy*.h, on one line or many,
needs a Doxygen comment directly before it which has:

  - a summary
  - a @param for each parameter, and none for a parameter that is not there
  - a @return if the function returns something, and none if it does not

A second declaration of a function in the same header (such as the stub in an
#else branch) is covered by the comment on the first.

Names of loopy functions and constants in header comments, README.md,
CONTRIBUTING.md and docs/*.md must exist. Names with Xxx or Thing in them are
placeholders. Only docs/ARCHITECTURE.md may name what no header declares.

Usage:
  tools/audit_doxygen_coverage.py [--fail-on-missing] [--full] [--verbose]

Options:
  --fail-on-missing   Exit with code 1 if anything was found
  --full              List all files, not only those with findings
  --verbose           List every function
  --dir DIR           Directory with the headers (default: src of this project)
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The documents that describe the implementation, and so may name its parts
INTERNAL_DOCS = {"ARCHITECTURE.md"}

COMMENT = re.compile(r"/\*.*?\*/|//[^\n]*", re.S)
DIRECTIVE = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
ATTRIBUTE = re.compile(
    r"\b(?:__attribute__|__declspec|LOOPY_DEPRECATED)\s*"
    r"\((?:[^()]|\((?:[^()]|\([^()]*\))*\))*\)"
)
QUALIFIER = re.compile(r"\b(?:static|inline|extern|DK_\w+)\b")
PARAM = re.compile(
    r"[@\\]param(?:\s*\[[^\]]*\])?\s+"
    r"((?:\w+|\.\.\.)(?:\s*,\s*(?:\w+|\.\.\.))*)"
)
RETURN = re.compile(r"[@\\](?:returns?|retval|result)\b")
COPIED = re.compile(r"[@\\]copydoc\b")
REFERENCE = re.compile(
    r"\bloopy[A-Z]\w*(?=\s*\()|(?<=@see )loopy[A-Z]\w*|\bLOOPY_[A-Z]\w*\b(?!\*)"
)
PLACEHOLDER = re.compile(r"Xxx|Thing|XXX")


@dataclass(frozen=True)
class Function:
    """A function as a header declares it"""

    name: str
    line: int
    params: tuple[str, ...]
    returns: bool
    comment: str | None  # the Doxygen comment directly before it


@dataclass
class Report:
    """What was found in one file"""

    functions: int = 0
    documented: int = 0
    findings: list[tuple[int, str, str]] = field(default_factory=list)


def blank(match: re.Match[str]) -> str:
    """Spaces in place of a match, so that offsets and lines stay"""
    return re.sub(r"[^\n]", " ", match.group())


def line_of(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def split_params(params: str) -> tuple[str, ...]:
    """The names in a parameter list"""
    names = []
    depth = 0
    current = ""
    for char in params + ",":
        depth += (char in "([") - (char in ")]")
        if char != "," or depth:
            current += char
            continue

        current = current.strip()
        name = re.search(r"\(\s*\*\s*(\w+)", current) or re.search(
            r"(\w+|\.\.\.)\s*(?:\[[^\]]*\]\s*)*$", current
        )
        if name and current != "void":
            names.append(name.group(1))
        current = ""

    return tuple(names)


def find_functions(text: str) -> list[Function]:
    """All functions at file scope, in order"""
    comments = list(COMMENT.finditer(text))
    code = DIRECTIVE.sub(blank, COMMENT.sub(blank, text))
    code = re.sub(r'extern\s+"C"\s*\{', blank, code)
    code = ATTRIBUTE.sub(blank, code)

    # Statements end at a ';', or at the '{' of a body, outside of any body
    statements = []
    depth = start = 0
    for offset, char in enumerate(code):
        if char == "{":
            if depth == 0:
                statements.append((start, offset))
            depth += 1
        elif char == "}":
            depth = max(0, depth - 1)
            start = offset + 1
        elif char == ";" and depth == 0:
            statements.append((start, offset))
            start = offset + 1

    functions = []
    for start, end in statements:
        statement = code[start:end]
        start += len(statement) - len(statement.lstrip())
        statement = statement.strip()
        name = re.search(r"\b(\w+)\s*\(", statement)
        if (
            not name
            or "=" in statement[: name.start()]
            or re.match(r"typedef\b|_Static_assert\b", statement)
        ):
            continue

        before = [c for c in comments if c.end() <= start]
        comment = None
        if before and not code[before[-1].end() : start].strip():
            if re.match(r"/\*[*!][^*/]", before[-1].group()):
                comment = before[-1].group()

        result = QUALIFIER.sub("", statement[: name.start()]).strip()
        functions.append(
            Function(
                name=name.group(1),
                line=line_of(text, start),
                params=split_params(statement[name.end() : statement.rfind(")")]),
                returns=result != "void",
                comment=comment,
            )
        )

    return functions


def problems_of(function: Function) -> list[str]:
    """What the comment of a function lacks, or has too much"""
    comment = function.comment
    if comment is None:
        return ["no Doxygen comment"]

    if COPIED.search(comment):
        return []

    problems = []
    text = re.sub(r"^\s*(?:/\*[*!]|\*/|\*)", "", comment, flags=re.M).strip()
    if re.match(r"[@\\](?!brief\b)", text) or not re.search(r"\w", text):
        problems.append("no summary")

    described = {
        name.strip() for m in PARAM.finditer(comment) for name in m.group(1).split(",")
    }
    problems += [f"no @param {p}" for p in function.params if p not in described]
    problems += [
        f"@param {p} is not a parameter"
        for p in sorted(described - set(function.params))
    ]
    has_return = bool(RETURN.search(comment))
    if function.returns and not has_return:
        problems.append("no @return")
    elif has_return and not function.returns:
        problems.append("@return, but it returns nothing")

    return problems


def audit_functions(text: str) -> tuple[Report, list[tuple[Function, bool]]]:
    """Audit the functions of one header"""
    report = Report()
    seen: dict[str, bool] = {}
    checked = []
    for function in find_functions(text):
        if function.name in seen and function.comment is None:
            continue

        problems = problems_of(function)
        seen[function.name] = True
        report.functions += 1
        report.documented += not problems
        report.findings += [(function.line, function.name, p) for p in problems]
        checked.append((function, not problems))

    return report, checked


def audit_references(
    text: str, known: set[str], *, comments_only: bool
) -> list[tuple[int, str, str]]:
    """Names of loopy's that do not exist"""
    spans = (
        [(m.start(), m.group()) for m in COMMENT.finditer(text)]
        if comments_only
        else [(0, text)]
    )
    return [
        (line_of(text, start + m.start()), m.group(), "does not exist")
        for start, span in spans
        for m in REFERENCE.finditer(span)
        if m.group() not in known
        and not PLACEHOLDER.search(m.group())
        and not m.group().endswith("_")
    ]


def names_in(paths: list[Path]) -> set[str]:
    """All of loopy's names in the code of some files"""
    names: set[str] = set()
    for path in paths:
        code = COMMENT.sub(blank, path.read_text(encoding="utf-8"))
        names.update(re.findall(r"\b(?:loopy|LOOPY_)\w+", code))

    return names


def audit(src: Path, verbose: bool = False) -> dict[str, Report]:
    """Audit the headers in a directory, and the documents beside it"""
    headers = sorted(src.glob("loopy*.h"))
    if not headers:
        sys.exit(f"Error: no loopy*.h files found in {src}")

    public = names_in(headers)
    internal = public | names_in(sorted(src.glob("loopy*.c")))
    reports = {}
    for header in headers:
        text = header.read_text(encoding="utf-8")
        report, checked = audit_functions(text)
        report.findings += audit_references(text, public, comments_only=True)
        reports[f"{src.name}/{header.name}"] = report
        if verbose:
            print(f"\n{header.name}:")
            for function, complete in checked:
                mark = "✓" if complete else "✗"
                print(f"  {mark} {function.name} (line {function.line})")

    root = src.resolve().parent
    documents = [root / "README.md", root / "CONTRIBUTING.md"]
    for document in [*documents, *sorted((root / "docs").glob("*.md"))]:
        if document.exists():
            known = internal if document.name in INTERNAL_DOCS else public
            text = document.read_text(encoding="utf-8")
            reports[str(document.relative_to(root))] = Report(
                findings=audit_references(text, known, comments_only=False)
            )

    return reports


def print_reports(reports: dict[str, Report], full: bool) -> bool:
    """Print what was found. Returns whether that is nothing."""
    for name, report in reports.items():
        if report.findings or full:
            coverage = (
                f" ({report.documented}/{report.functions} functions documented)"
                if report.functions
                else ""
            )
            print(f"\n{name}{coverage}")
            for line, subject, problem in sorted(report.findings):
                print(f"  {name}:{line}: {subject}: {problem}")

    functions = sum(r.functions for r in reports.values())
    documented = sum(r.documented for r in reports.values())
    findings = sum(len(r.findings) for r in reports.values())
    coverage = 100 * documented / functions if functions else 100
    print(
        f"\n{'✗' if findings else '✓'} {documented}/{functions} functions "
        f"documented ({coverage:.1f}%), {findings} findings "
        f"in {len(reports)} files"
    )
    return not findings


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Audit the Doxygen documentation of the loopy headers"
    )
    parser.add_argument(
        "--fail-on-missing",
        action="store_true",
        help="exit with code 1 if anything was found",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="list all files (default: only those with findings)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true", help="list every function"
    )
    parser.add_argument(
        "--dir",
        type=Path,
        default=ROOT / "src",
        help="directory with the headers (default: src of this project)",
    )
    args = parser.parse_args()
    clean = print_reports(audit(args.dir, args.verbose), args.full)
    return 1 if args.fail_on_missing and not clean else 0


if __name__ == "__main__":
    sys.exit(main())
