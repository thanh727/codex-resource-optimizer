import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"plugins/cro/tools"))
from cro_context_index import ContextIndex, Evidence, Section, capacity_budget, digest
from cro_model_policy import execution_effort
from cro_release_metrics import measurements
from cro_targeted_retry import apply_retry, plan_retry


class ContextTests(unittest.TestCase):
    def setUp(self):
        self.data = {("study","methods"):Section("r1","Method evidence"),
                     ("study","results"):Section("r1","Outcome evidence")}
        method = Evidence("method","study","r1","methods",digest("Method evidence"),"workspace",
                          ("review",),"validated",(("study","methods",digest("Method evidence")),))
        self.index = ContextIndex("workspace",[method,method.__class__(
            **(vars(method)|{"id":"second"}))], lambda _scope,a,s:self.data[a,s],
            lambda scope,actor,task,a,s:scope=="workspace" and actor in {"writer","reviewer"} and task=="review")

    def build(self, **kwargs):
        return self.index.construct(**({"actor":"reviewer","task":"review","instructions":"Review.",
                                      "required":("method",),"validated":("method",)}|kwargs))

    def test_native_context_reuse_scope_and_selective_invalidation(self):
        self.data[("study","methods")] = Section("r2","Method evidence")
        self.data[("study","results")] = Section("r2","Updated result")
        packet=self.build(required=("method","second","method"), complete_artifacts={"study":("methods","results")})
        self.assertEqual(packet["text"].count("Method evidence"),1)
        self.assertIn("Updated result",packet["text"])
        self.assertEqual(packet["evidence"][0]["revision"],"r2")
        self.assertEqual(packet["duplicate_section_loads_avoided"],2)
        self.assertEqual(self.build(actor="writer")["text"],self.build()["text"])
        with self.assertRaises(PermissionError):
            self.build(actor="other_workspace")
        with self.assertRaises(ValueError):
            self.build(task="different_finding")
        self.data[("study","methods")] = Section("r3","Changed method")
        with self.assertRaisesRegex(ValueError,"content changed"):
            self.build()

    def test_context_checkpoint_contains_metadata_only(self):
        with tempfile.TemporaryDirectory() as workspace:
            self.index.checkpoint(Path(workspace))
            data=(Path(workspace)/"context-index.json").read_text()
            self.assertIn(digest("Method evidence"),data)
            self.assertNotIn("Method evidence",data)

    def test_capacity_counts_required_context_and_keeps_transport_limit(self):
        self.assertGreater(capacity_budget("Data "*20000, capacity=475000, reserved_output=10000,
                                            ambient=2000, history=1000)["frame_bytes"],32768)
        with self.assertRaisesRegex(ValueError,"tokens"):
            capacity_budget("A"*1000,capacity=1000,reserved_output=300,ambient=100,tool_output=500)
        with self.assertRaisesRegex(ValueError,"transport"):
            capacity_budget("A"*1000,capacity=1000,reserved_output=50,ambient=20,wire_bytes=500)

    def test_targeted_retry_uses_only_plugin_approved_ids(self):
        source={"a":"valid","b":"error"}
        plan=plan_retry(source,["b"],resolve_component=lambda key:"reviewed evidence",
                        authorize=lambda ids:ids==["b"])
        self.assertEqual(plan["preserved"],["a"])
        self.assertEqual(apply_retry(source,plan,{"b":"fixed"},validate=lambda r:r["b"]=="fixed"),
                         {"a":"valid","b":"fixed"})
        with self.assertRaisesRegex(ValueError,"stale"):
            apply_retry(source|{"a":"changed"},plan,{"b":"fixed"},validate=lambda _:True)
        with self.assertRaises(ValueError):
            apply_retry(source,plan,{"a":"drop","b":"fixed"},validate=lambda _:True)

    def test_reasoning_scope_and_observed_rates(self):
        self.assertEqual(execution_effort({"risk":"low","complexity":"medium"},
                         {"plugin_approved_component_repair":True,"unresolved_complexity":"low"}),"low")
        self.assertEqual(execution_effort({"risk":"medium","complexity":"medium"},
                         {"full_source":True,"structured_evidence":True}),"high")
        with self.assertRaises(ValueError):
            execution_effort({"risk":"low","complexity":"low"},{"minimum_effort":"xhigh"})
        event={"kind":"dispatch","status":"COMPLETED","decision":{"task":"t"},
               "receipt":{"turn_id":"1","configured":{"model":"gpt-6.2-sol"},"service_tier":"standard",
                          "context_sections_reused":4,"usage":{"inputTokens":100,"cachedInputTokens":10,
                                                               "outputTokens":20,"reasoningOutputTokens":7}}}
        check=measurements([event,{"kind":"quality","task":"t","verdict":"PASS"}],
                           {("gpt-6.2-sol","standard"):(50,2.5,250)})
        self.assertEqual(check["all_attributable_turn_cost"]["measured_credits"],"0.009525")
        self.assertEqual(check["context_local_reuse"],4)
        self.assertEqual(check["provider_cached_input_tokens"],10)
        self.assertEqual(check["first_attempt_passes"],1)
        self.assertIsNone(measurements([event],{})["all_attributable_turn_cost"]["measured_credits"])
