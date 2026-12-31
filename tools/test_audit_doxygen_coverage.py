#!/usr/bin/env python3
"""Tests of audit_doxygen_coverage.py: python3 tools/test_audit_doxygen_coverage.py"""

import unittest

from audit_doxygen_coverage import audit_functions, audit_references, find_functions


def problems(header: str) -> list[str]:
    report, _ = audit_functions(header)
    return [f"{name}: {problem}" for _, name, problem in report.findings]


class Functions(unittest.TestCase):
    def test_declaration_on_many_lines_is_found(self):
        header = "bool loopyA(int a,\n            int b);\n"
        self.assertEqual(problems(header), ["loopyA: no Doxygen comment"])

    def test_result_on_its_own_line_is_found(self):
        (function,) = find_functions("loopyPool *\nloopyPoolNew(int count);\n")
        self.assertEqual((function.name, function.line), ("loopyPoolNew", 1))
        self.assertTrue(function.returns)

    def test_comment_of_something_else_does_not_count(self):
        header = "/** About a type. */\ntypedef int loopyT;\nvoid loopyA(void);\n"
        self.assertEqual(problems(header), ["loopyA: no Doxygen comment"])

    def test_plain_comment_does_not_count(self):
        self.assertEqual(
            problems("/* Does it. */\nvoid loopyA(void);\n"),
            ["loopyA: no Doxygen comment"],
        )

    def test_one_comment_covers_one_function(self):
        header = "/** Does it. */\nvoid loopyA(void);\nvoid loopyB(void);\n"
        self.assertEqual(problems(header), ["loopyB: no Doxygen comment"])

    def test_stub_is_covered_by_the_declaration(self):
        header = (
            "#if HAVE\n/** Does it. */\nvoid loopyA(void);\n#else\n"
            "static inline void loopyA(void) {\n    loopyB();\n}\n#endif\n"
        )
        report, _ = audit_functions(header)
        self.assertEqual((report.functions, report.findings), (1, []))

    def test_types_macros_and_members_are_not_functions(self):
        header = (
            "typedef void loopyCallback(int a);\n"
            "#define LOOPY_CALL(a) \\\n    loopyA(a);\n"
            "struct loopyS {\n    void (*cb)(int);\n    int b;\n};\n"
        )
        self.assertEqual(find_functions(header), [])

    def test_attribute_is_not_the_name(self):
        (function,) = find_functions(
            'LOOPY_DEPRECATED("Use loopyB() instead")\nvoid loopyA(int a);\n'
        )
        self.assertEqual((function.name, function.params), ("loopyA", ("a",)))


class Comments(unittest.TestCase):
    def test_complete(self):
        header = (
            "/**\n * Does it.\n *\n * @param[in] a One\n * @param fds, n Others\n"
            " * @param cb Called\n * @param ... More\n * @return true if done\n */\n"
            "bool loopyA(const char *a, int fds[2], int n, void (*cb)(int, int),"
            " ...);\n"
        )
        self.assertEqual(problems(header), [])

    def test_missing_and_stale(self):
        header = (
            "/**\n * @param b Renamed\n */\nint loopyA(int a);\n"
            "/**\n * Does it.\n *\n * @return Nothing\n */\nvoid loopyB(void);\n"
        )
        self.assertEqual(
            problems(header),
            [
                "loopyA: no summary",
                "loopyA: no @param a",
                "loopyA: @param b is not a parameter",
                "loopyA: no @return",
                "loopyB: @return, but it returns nothing",
            ],
        )


class References(unittest.TestCase):
    def test_unknown_names(self):
        text = "Call loopyA() or loopyGone(), not loopyXxxNew().\nLOOPY_OK, LOOPY_NO\n"
        found = audit_references(text, {"loopyA", "LOOPY_OK"}, comments_only=False)
        self.assertEqual(
            [(line, name) for line, name, _ in found],
            [(1, "loopyGone"), (2, "LOOPY_NO")],
        )

    def test_code_of_a_header_is_not_a_comment(self):
        self.assertEqual(
            audit_references("void loopyA(int);\n", set(), comments_only=True), []
        )


if __name__ == "__main__":
    unittest.main()
