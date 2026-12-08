import json
import os
import pathlib
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from harness import ROOT
from multi_hub.__main__ import _resolve_config
from multi_hub.adapters import DshHeadlessAdapter
from multi_hub.config import resolve_route, validate_route_reasoning
from multi_hub.model_catalog import discover_catalog


class PortableSetupTests(unittest.TestCase):
    def test_uses_local_config_after_clone(self):
        with tempfile.TemporaryDirectory() as folder:
            checkout = pathlib.Path(folder)
            (checkout / "config.example.json").write_text('{"http":{"port":8110}}', encoding="utf-8")
            (checkout / "config.json").write_text('{"http":{"port":8111}}', encoding="utf-8")
            with patch("pathlib.Path.cwd", return_value=checkout), patch.dict(os.environ, {"MULTI_HUB_CONFIG": ""}):
                self.assertEqual(_resolve_config(SimpleNamespace(config=None))["http"]["port"], 8111)
                (checkout / "config.json").unlink()
                self.assertEqual(_resolve_config(SimpleNamespace(config=None))["http"]["port"], 8110)

    def test_dsh_catalog_keeps_credentials_and_equal_model_names_separate(self):
        with tempfile.TemporaryDirectory() as folder:
            workspace = pathlib.Path(folder)
            profile = workspace / "profiles" / "headless"
            profile.mkdir(parents=True)
            (profile / "cordis.patch.yml").write_text(
                """
- id: llm-pi-ai
  config:
    providers:
      provider-a:
        apiKeyEnv: FIRST_FIXTURE_KEY
        apiKey: hidden-profile-fixture
        models:
          - id: shared-model
            reasoningEfforts:
              high: high
""",
                encoding="utf-8",
            )
            (workspace / "cordis.patch.yml").write_text(
                """
- insert:
    - id: provider-b
      name: '@deepseek-ai/dsh-llm-pi-ai/provider'
      config:
        provider: provider-b
        apiKeyEnv: SECOND_FIXTURE_KEY
        models:
          - id: shared-model
            reasoningEfforts:
              low: low
""",
                encoding="utf-8",
            )
            env = {"MULTI_HUB_DISABLE_LIVE_CATALOG": "0",
                   "FIRST_FIXTURE_KEY": "first-fixture", "SECOND_FIXTURE_KEY": "second-fixture"}
            config = {"dsh": {"home": str(workspace), "api_key_env": ["FIRST_FIXTURE_KEY", "SECOND_FIXTURE_KEY"]},
                      "codex": {"home": str(workspace)}, "antigravity": {"probe_models": False}}
            with patch.dict(os.environ, env):
                catalog = discover_catalog(config, force_refresh=True)
                names = {route["route_name"] for route in catalog["dynamic_routes"]}
                self.assertTrue({"catalog:dsh:provider-a/shared-model", "catalog:dsh:provider-b/shared-model"} <= names)
                self.assertNotIn("hidden-profile-fixture", json.dumps(catalog))
                for provider, effort, key in (("provider-a", "high", "FIRST_FIXTURE_KEY"),
                                              ("provider-b", "low", "SECOND_FIXTURE_KEY")):
                    name = f"catalog:dsh:{provider}/shared-model"
                    route = validate_route_reasoning(config, resolve_route(config, name, catalog=catalog), catalog=catalog)
                    self.assertEqual((route["provider"], route["model"], route["reasoning"]),
                                     (provider, "shared-model", effort))
                    adapter = DshHeadlessAdapter(route, config["dsh"], workspace)
                    child_env = adapter.build_env()
                    self.assertEqual({name: child_env[name] for name in env if name.endswith("_KEY") and name in child_env},
                                     {key: env[key]})
                    self.assertEqual(pathlib.Path(child_env["DSH_HOME"]), workspace)
                    self.assertIn(f'provider: "{provider}"', adapter.write_patch(provider).read_text(encoding="utf-8"))

    def test_bundled_dispatcher_is_available_without_configuration(self):
        from multi_hub.adms_bridge import AdmsBridge

        with patch.dict(os.environ, {"MULTI_HUB_ADMS_DIR": ""}):
            bridge = AdmsBridge({}, None)
            self.assertEqual(bridge.skill_dir, ROOT / "vendor" / "ad-multi-sys")
            self.assertTrue(bridge.preflight()["multi_py_present"])
