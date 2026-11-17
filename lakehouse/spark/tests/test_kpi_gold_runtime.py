"""KPI bundle identity, fail-closed routing and publication safety."""
import os
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from dbt_gold_contract import (identity, outputs, require_config, source_table,
                               build_variables, validation_contract, SQL_VALIDATION_CONTRACT)
from kpi_gold_orchestration import CONFIG, execute


class KpiGoldContractTest(unittest.TestCase):
    def test_five_owned_aliases_and_source(self):
        require_config(CONFIG)
        aliases = outputs(CONFIG.dataset, "test-run")
        self.assertEqual(len(aliases), 5)
        self.assertEqual(aliases["kpi_tong_hop_don_vi"], identity(CONFIG.dataset, "test-run")[2])
        self.assertNotEqual(aliases, outputs(CONFIG.dataset, "other-run"))
        self.assertEqual(source_table(CONFIG.dataset), CONFIG.silver_table)
        self.assertEqual(build_variables(CONFIG.dataset, "test-run"), {"kpi_aliases": aliases})

    def test_existing_api_contracts_are_unchanged(self):
        for dataset, primary, variable in [
            ("education.learning_outcomes", "learning_outcomes_metrics", "learning_gold_alias"),
            ("education.teaching_progress", "teaching_progress_metrics", "gold_alias")]:
            self.assertEqual(validation_contract(dataset), SQL_VALIDATION_CONTRACT)
            self.assertEqual(build_variables(dataset, "run")[variable], outputs(dataset, "run")[primary])
        self.assertNotEqual(validation_contract(CONFIG.dataset), SQL_VALIDATION_CONTRACT)

    def test_k1_refuses_main_or_unrelated_target_before_importing_runtime(self):
        for ref in ("main", "", "dbt_gold_test_api"):
            with self.subTest(ref=ref), patch.dict(os.environ, {"GOLD_TARGET_REF": ref}):
                with self.assertRaises(ValueError):
                    execute("publish", "test")

    def test_sandbox_dispatch_uses_shared_runtime(self):
        with patch.dict(os.environ, {"GOLD_TARGET_REF": "dbt_gold_test_kpi_unit"}), patch("dbt_gold_runtime.prepare") as prepare:
            execute("prepare", "unit")
            prepare.assert_called_once_with(CONFIG, "unit")

    def test_direct_runtime_prepare_also_refuses_main(self):
        import dbt_gold_runtime as runtime
        with patch.dict(os.environ, {"GOLD_TARGET_REF": "main"}), patch.object(runtime, "load", return_value=None), patch.object(runtime, "head") as head:
            with self.assertRaises(ValueError):
                runtime.prepare(CONFIG, "unit")
            head.assert_not_called()

    def test_production_requires_mode_and_universal_identity(self):
        from kpi_gold_orchestration import validate_target
        with patch.dict(os.environ, {"KPI_GOLD_MODE": "universal"}):
            validate_target("main", "universal_lakehouse_pipeline::manual-one")
            for target, run in (("main","manual-one"),("main","universal_lakehouse_pipeline::"),
                                ("other","universal_lakehouse_pipeline::manual-one")):
                with self.assertRaises(ValueError):validate_target(target,run)
        with patch.dict(os.environ, {"KPI_GOLD_MODE": "sandbox"}):
            with self.assertRaises(ValueError):validate_target("main","universal_lakehouse_pipeline::manual-one")

    def test_completed_checks_all_five_published_pointers(self):
        from kpi_gold_orchestration import completed
        from dbt_gold_contract import KPI_OUTPUTS
        import dbt_gold_runtime as runtime
        state = {"phase":"published","published_hash":"h","target_ref":"main",
                 "candidate_contents":{name:{"type":"ICEBERG_TABLE","metadataLocation":"s3://"+name} for name in KPI_OUTPUTS}}
        with patch.object(runtime,"load",return_value=state),patch.object(runtime,"head",return_value="current"),patch.object(runtime,"content",side_effect=lambda target,key,h:state['candidate_contents'][key.split('.')[-1]]):
            self.assertEqual(len(completed("run")["gold_tables"]),5)
        with patch.object(runtime,"load",return_value=state),patch.object(runtime,"head",return_value="current"),patch.object(runtime,"content",return_value=None),self.assertRaises(RuntimeError):completed("run")


class KpiJavaMetadataGuardTest(unittest.TestCase):
    """Compile and execute the real Java argument gate; never open a catalog."""

    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory(prefix="kpi-java-guard-")
        cls.addClassCleanup(cls.directory.cleanup)
        folder = Path(cls.directory.name)
        classpath = os.environ.get("DBT_ICEBERG_CLASSPATH")
        if not classpath:
            spec = importlib.util.find_spec("pyspark")
            if spec is None:
                raise RuntimeError("Run Java guard tests in the scheduler with its Iceberg classpath")
            classpath = str(Path(spec.origin).parent / "jars/*") + os.pathsep + "/opt/spark/extra-jars/*"
        source = Path(__file__).resolve().parents[1] / "java/GoldMetadataGuard.java"
        harness = folder / "GuardArgumentsProbe.java"
        harness.write_text('''public final class GuardArgumentsProbe {
    public static void main(String[] args) {
        try {
            GoldMetadataGuard.validateArguments(args);
            System.out.println("ACCEPT");
        } catch (IllegalArgumentException expected) {
            System.out.println("REJECT");
        }
    }
}
''', encoding="utf-8")
        result = subprocess.run(["javac", "-cp", classpath, "-d", str(folder), str(source), str(harness)],
                                capture_output=True, text=True, timeout=60)
        if result.returncode:
            raise RuntimeError("Java guard test compilation failed: " + result.stderr[-2000:])
        cls.classpath = str(folder) + os.pathsep + classpath

    def probe(self, args, expected):
        result = subprocess.run(["java", "-Xmx64m", "-cp", self.classpath, "GuardArgumentsProbe", *args],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), expected)

    def test_real_java_guard_accepts_kpi_and_existing_api_bundles(self):
        for dataset in ("kpi.cusc", "education.learning_outcomes", "education.teaching_progress"):
            with self.subTest(dataset=dataset):
                _, ref, _ = identity(dataset, "guard-unit")
                self.probe([ref, *outputs(dataset, "guard-unit").values()], "ACCEPT")

    def test_real_java_guard_rejects_wrong_ref_suffix_or_unknown_table(self):
        _, ref, _ = identity("kpi.cusc", "guard-unit")
        aliases = list(outputs("kpi.cusc", "guard-unit").values())
        other_alias = next(iter(outputs("kpi.cusc", "another-run").values()))
        for args in ([], [ref], ["main", aliases[0]],
                     ["dbt_gold_test_kpi_unit", aliases[0]],
                     [ref, other_alias], [ref, aliases[0], other_alias],
                     [ref, "arbitrary_table_" + ref.removeprefix("dbt_gold_")],
                     [ref, "kpi_tong_hop_don_vi"], [ref, "gold." + aliases[0]]):
            with self.subTest(args=args):
                self.probe(args, "REJECT")
