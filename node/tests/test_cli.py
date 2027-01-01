"""CLI (scripts/boveda.py): análisis de argumentos, guiones y utilidades. Sin red."""
from __future__ import annotations

import contextlib
import importlib.util
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CLI_PATH = Path(__file__).resolve().parents[2] / "scripts" / "boveda.py"
spec = importlib.util.spec_from_file_location("boveda_cli", CLI_PATH)
cli = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cli)  # type: ignore[union-attr]


class ParserTest(unittest.TestCase):
    def parse(self, *argv: str):
        return cli.build_parser().parse_args(list(argv))

    def test_every_documented_command_parses(self) -> None:
        for argv in (["up", "--nodes", "5"], ["down", "--keep-data"], ["status"], ["nodes"], ["add", "-c", "3"],
                     ["kill", "node2"], ["start", "node2"], ["pause", "node2"], ["drain", "node3"],
                     ["weight", "node1", "2.5"], ["remove", "node4", "--wipe", "--forget"],
                     ["put", "f.txt", "k"], ["put", "--text", "hola", "k"], ["get", "k", "out.bin"], ["head", "k"],
                     ["rm", "k"], ["ls", "fotos/"], ["buckets"], ["where", "k"], ["fill", "10", "--size", "1MB"],
                     ["repair"], ["scrub", "node1"], ["check"], ["wait", "converged"], ["wait", "node2", "DOWN"],
                     ["events", "5", "-f"], ["partition", "node1,node2", "node3"], ["isolate", "node1"], ["heal"],
                     ["slow", "node2", "500"], ["loss", "node2", "0.2"], ["corrupt", "k", "node1"], ["orphan", "node1"],
                     ["local", "up", "-n", "4"], ["local", "kill", "node2"], ["run", "x.txt", "a", "b", "--yes"]):
            args = self.parse(*argv)
            self.assertTrue(callable(args.fn), argv)

    def test_global_options(self) -> None:
        args = self.parse("--via", "node3", "-b", "fotos", "--json", "ls")
        self.assertEqual((args.via, args.bucket, args.json), ("node3", "fotos", True))


class HelpersTest(unittest.TestCase):
    def test_parse_size(self) -> None:
        self.assertEqual(cli.parse_size("500"), 500)
        self.assertEqual(cli.parse_size("10KB"), 10 * 1024)
        self.assertEqual(cli.parse_size("4mb"), 4 * 1024 * 1024)
        self.assertEqual(cli.parse_size("1.5K"), 1536)
        with self.assertRaises(SystemExit):
            cli.parse_size("mucho")

    def test_fmt_bytes(self) -> None:
        self.assertEqual(cli.fmt_bytes(12), "12 B")
        self.assertEqual(cli.fmt_bytes(2048), "2.0 KB")
        self.assertEqual(cli.fmt_bytes(None), "-")

    def test_obj_path_quotes_keys(self) -> None:
        self.assertEqual(cli.obj_path("b", "a b/ñ.txt"), "/buckets/b/objects/a%20b/%C3%B1.txt")

    def test_skip_global_options(self) -> None:
        self.assertEqual(cli._skip_globals(["-b", "x", "--via", "n1", "put", "f"]), ["put", "f"])
        self.assertEqual(cli._skip_globals(["--json", "ls"]), ["ls"])

    def test_table_aligns_ignoring_colors(self) -> None:
        out = cli.table([["\033[32mok\033[0m", "x"]], ["A", "B"])
        self.assertIn("ok", out)


class ScenarioTest(unittest.TestCase):
    @staticmethod
    def shell_python(code: str) -> str:
        """Construye un comando de shell portable para probar la acción `!`."""
        return subprocess.list2cmdline([sys.executable, "-c", code])

    def run_script(self, text: str, *params: str) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "guion.txt"
            path.write_text(text, encoding="utf-8")
            buf = io.StringIO()
            code = 0
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
                try:
                    cli.main(["run", str(path), *params, "--yes"])
                except SystemExit as exc:
                    code = exc.code if isinstance(exc.code, int) else 1
            return code, buf.getvalue()

    def test_echo_sleep_and_shell(self) -> None:
        code, out = self.run_script(
            f"# comentario\necho Hola $1\nsleep 0\n!{self.shell_python('pass')}\n", "mundo"
        )
        self.assertEqual(code, 0, out)
        self.assertIn("Hola mundo", out)
        self.assertIn("2/2 acciones correctas", out)

    def test_optional_and_expected_failures(self) -> None:
        fail = self.shell_python("raise SystemExit(1)")
        code, out = self.run_script(f"-!{fail}\n?!{fail}\n")
        self.assertEqual(code, 0, out)  # '-' tolera el fallo y '?' lo exige
        code, out = self.run_script(f"?!{self.shell_python('pass')}\n")
        self.assertEqual(code, 1)
        self.assertIn("debía fallar", out)

    def test_dash_option_is_not_optional_marker(self) -> None:
        code, out = self.run_script(f"!{self.shell_python('raise SystemExit(1)')}\necho no llega\n")
        self.assertEqual(code, 1)
        self.assertNotIn("no llega", out)

    def test_missing_local_file_stops_before_running_anything(self) -> None:
        code, out = self.run_script("!echo NO-DEBE-EJECUTARSE\n-b x put /no/existe.txt clave\n")
        self.assertNotEqual(code, 0)
        self.assertNotIn("NO-DEBE-EJECUTARSE", out)

    def test_missing_parameter_is_reported(self) -> None:
        code, _ = self.run_script("echo $3\n", "a")
        self.assertNotEqual(code, 0)


if __name__ == "__main__":
    unittest.main()
