"""Offline acceptance for adaptive guidance and capability-constrained planning."""
from contextlib import contextmanager
from datetime import datetime,timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"plugins/cro/tools"))
from cro_adaptive import adoption_summary, task_guidance
from cro_advisory import lifecycle_advice
from cro_budget import budget_advice
from cro_checkpoint import prepare,restore
from cro_evolution import ensure,record_evidence
from cro_learning import evaluate
from cro_observe_ingest import cro_command
from cro_observe_store import ZONE,connect,insert_cro
from cro_registry import LocalRegistryCache,compare_performance,resource_registry
from cro_router_v2 import plan
from cro_routing import MockAdapter

NOW=datetime(2026,12,20,7,tzinfo=ZONE)
STAMP=NOW.isoformat()
POLICY="a"*64


def task():
    return dict(schema=1,package="example",task="validation",complexity="medium",risk="medium",
                independent_review=False,sensitivity="internal",budget=None,preserve_output_detail=True,
                allow_fallback=False,allow_escalation=True,capabilities=["software_engineering"],
                input_modalities=["text"],output_modalities=["text"],tools=[],quality_gates=["acceptance"],
                environments=["owner-local"],initiator="desktop",parent={"model":"fixture-parent","reasoning":"medium"},
                requested_worker=None)


def resource(ident,interface,model=None,efforts=None,**kw):
    return dict(id=ident,interface=interface,runtime="fixture-runtime",runtime_version="fixture-1",status="verified",
                observed_at=STAMP,max_age_seconds=7200,source="verified_local",authorized=True,environment="owner-local",
                sensitivities=["internal"],capabilities=["software_engineering"],input_modalities=["text"],
                output_modalities=["text"],tools=[],model=model,efforts=efforts,context_window=None,
                independent_agent=False,cost=None,confidence="high") | kw


def observation(ident,subject,model,effort,**kw):
    return dict(id=ident,package="example",resource=subject,task="validation",workload="case-a",rubric="acceptance",
                runtime_version="fixture-1",capabilities=["software_engineering"],
                requested={"model":model,"reasoning":effort},effective={"model":model,"reasoning":effort},
                provenance="production",evidence_reference="synthetic-proof",verified=True,independent_quality="passed",
                owner_acceptance="accepted",completion="completed",metrics={"duration_ms":900,"critical_defects":0}) | kw


def route_request(tasks=None, resources=None, observations=None):
    default=[resource("parent","existing_session","fixture-parent",["medium"]),
             resource("local","local"),resource("worker","app_server","fixture-worker",["high"],independent_agent=True)]
    rows=resources if resources is not None else default
    return dict(schema=2,task=tasks or task(),capabilities=["software_engineering"],as_of=STAMP,
                resources=dict(schema=2,version="snapshot-1",entries=rows),
                performance=dict(schema=2,version="evidence-1",entries=observations or []),workload="case-a",
                delegation_overhead_ms=None,authorization=dict(owner_approved=True,resources=[r["id"] for r in rows],
                    environments=["owner-local"],purpose="advisory"))


def example_checkpoint(root):
    original=root/"evidence.txt"
    original.write_text("verified fixture evidence")
    return dict(schema=2,created_at=STAMP,max_age_seconds=3600,policy_sha256=POLICY,goal="Complete fixture",
                scope="Single package fixture",phase="verification",decisions=[dict(key="scope",status="authorized",
                reference="decisions-1")],constraints=["Keep acceptance evidence"],completed=["Retained evidence"],
                references=[dict(id="evidence",path=original.name,sha256=sha256(original.read_bytes()).hexdigest())],
                acceptance=[dict(criterion="Required evidence",status="passed",evidence="evidence")],
                unresolved=[],approvals=[dict(key="publication",status="pending",reference="auth-2")],
                next_actions=["Run local fixture"],provenance={"runtime":"fixture","model":None,"execution":"local"})


class Adaptive(unittest.TestCase):
    def test_full_evidence_and_capture_precede_small_or_repeat_rules(self):
        base={"schema":1,"task":"manuscript","source_bytes":32,"source_unchanged":True,
              "prior_evidence_available":True,"prior_evidence_sufficient":True}
        self.assertEqual(task_guidance(base|{"full_evidence":True})["strategy"],"read_required_full_evidence")
        self.assertEqual(task_guidance(base|{"capture_incomplete":True})["strategy"],"recover_required_omitted_evidence")
        self.assertEqual(task_guidance(base)["strategy"],"reuse_verified_evidence")
        self.assertEqual(task_guidance({"schema":1,"task":"search","source_bytes":64})["strategy"],"read_directly")

    def test_size_policy_and_missing_invocation_do_not_establish_misses(self):
        asserted={"observed_event_key":"a","eligibility":"verified_miss","policy_loaded_verified":True}
        adoption=adoption_summary([asserted],{"a","b"},4)
        self.assertEqual(adoption["states"]["verified_miss"],0)
        self.assertEqual(adoption["unreviewed_candidates"],1)
        self.assertEqual(adoption["states"]["insufficient_evidence"],1)
        good=asserted|{"eligible_nonuse_verified":True,"equivalent_evidence_comparison":{"byte_difference":5}}
        self.assertEqual(adoption_summary([good],{"a"},0)["states"]["verified_miss"],1)

    def test_alternative_requires_completed_verified_chain(self):
        record=dict(observed_event_key="a",eligibility="verified_equivalent_non_cro",completed_chain_verified=True,
                    equivalent_evidence_verified=True,eligible_verified=True,
                    equivalent_evidence_comparison={"byte_difference":17})
        self.assertEqual(adoption_summary([record],{"a"},0)["verified_eligible"],1)
        self.assertEqual(adoption_summary([record|{"completed_chain_verified":False}],{"a"},0)["verified_eligible"],0)


class ContextLifecycle(unittest.TestCase):
    def test_checkpoint_recovers_exact_owner_state_after_transition(self):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            payload=example_checkpoint(root)
            sealed=prepare(payload,root)
            first=restore(sealed,root,policy_sha256=POLICY,as_of=STAMP)
            subsequent=restore(json.loads(json.dumps(sealed)),root,policy_sha256=POLICY,
                               as_of=(NOW+timedelta(seconds=20)).isoformat())
            self.assertEqual(first["restored_state"],subsequent["restored_state"])
            self.assertEqual(subsequent["restored_state"]["decisions"],payload["decisions"])
            self.assertFalse(subsequent["execution_permitted"])
            self.assertEqual(lifecycle_advice({"schema":2,"transition_observed":True,"checkpoint_status":"verified"})
                             ["recommendation"],"RESTORE_CHECKPOINT")

    def test_checkpoint_rejects_changed_stale_conflicting_and_cross_workspace(self):
        with TemporaryDirectory() as left,TemporaryDirectory() as right:
            root,other=Path(left),Path(right)
            payload=example_checkpoint(root)
            sealed=prepare(payload,root)
            self.assertIn("wrong_workspace",restore(sealed,other,policy_sha256=POLICY,as_of=STAMP)["reasons"])
            self.assertIn("policy_changed_or_unverified",restore(sealed,root,policy_sha256="b"*64,as_of=STAMP)["reasons"])
            self.assertIn("stale_or_future_checkpoint",restore(sealed,root,policy_sha256=POLICY,
                          as_of=(NOW+timedelta(hours=2)).isoformat())["reasons"])
            self.assertIsNone(restore(sealed|{"goal":"tampered"},root,policy_sha256=POLICY,as_of=STAMP)["restored_state"])
            (root/"evidence.txt").write_text("modified")
            self.assertIn("missing_or_changed_evidence",restore(sealed,root,policy_sha256=POLICY,as_of=STAMP)["reasons"])
            (root/"evidence.txt").unlink()
            self.assertFalse(restore(sealed,root,policy_sha256=POLICY,as_of=STAMP)["recoverable"])
            payload["decisions"].append(payload["decisions"][0]|{"status":"rejected"})
            with self.assertRaises(ValueError):
                restore(prepare(payload,root),root,policy_sha256=POLICY,as_of=STAMP)

    def test_no_symlink_escape_or_incomplete_continuation(self):
        with TemporaryDirectory() as left,TemporaryDirectory() as right:
            root,other=Path(left),Path(right)
            payload=example_checkpoint(root)
            (root/"evidence.txt").rename(other/"external.txt")
            (root/"evidence.txt").symlink_to(other/"external.txt")
            self.assertFalse(restore(prepare(payload,root),root,policy_sha256=POLICY,as_of=STAMP)["recoverable"])
            with self.assertRaises(ValueError):
                restore(prepare(payload|{"next_actions":[]},root),root,policy_sha256=POLICY,as_of=STAMP)

    def test_context_counters_and_untrusted_trigger_remain_unknown(self):
        value=lifecycle_advice({"schema":2,"checkpoint_status":"unknown","compaction_trigger":"manual",
                                "context_metrics":{"active_context":23456,"measurement_basis":"cumulative"}})
        self.assertEqual(value["recommendation"],"INSUFFICIENT_EVIDENCE")
        self.assertIsNone(value["active_context"])
        self.assertIsNone(value["compaction_trigger"])
        self.assertIsNone(value["compaction_attributed_usage"])
        self.assertFalse(value["automatic_compaction"])


class RegistryRouting(unittest.TestCase):
    def test_local_then_compatible_parent_and_no_automatic_execution(self):
        fixture=route_request()
        self.assertEqual(plan(fixture),plan(json.loads(json.dumps(fixture))))
        self.assertEqual(plan(fixture)["execution_mode"],"LOCAL")
        del fixture["resources"]["entries"][1]
        self.assertEqual(plan(fixture)["execution_mode"],"IN_PLACE")
        self.assertFalse(plan(fixture)["automatic_fallback"])
        self.assertIsNone(plan(fixture)["verified_effective_worker"])
        self.assertFalse(plan(fixture)["parent_settings_change"])

    def test_owner_privacy_reasoning_and_independence_are_hard_constraints(self):
        bad={"model":"fixture-worker","reasoning":"low"}
        fixture = route_request(task()|{"requested_worker":bad,"independent_review":True})
        self.assertEqual(plan(fixture)["execution_mode"],"ESCALATE")
        fixture["authorization"]["owner_approved"]=False
        self.assertEqual(plan(fixture)["execution_mode"],"BLOCKED")
        fixture=route_request(task()|{"sensitivity":"restricted"})
        self.assertIsNone(plan(fixture)["selected_resource"])
        fixture=route_request(task()|{"budget":{"owner_approved":True,"max_seconds":1}})
        self.assertIn("budget_unverified_or_exceeded",plan(fixture)["rejections"])

    def test_freshness_and_cache_invalidation(self):
        fixture=route_request()
        with TemporaryDirectory() as folder:
            path=Path(folder)/"registry"
            path.write_text(json.dumps(fixture["resources"]))
            cache=LocalRegistryCache()
            self.assertEqual(cache.read(path,STAMP)["availability"],{"verified":3})
            later=(NOW+timedelta(hours=3)).isoformat()
            self.assertEqual(cache.read(path,later)["availability"],{"stale":3})
            fixture["resources"]["entries"][0]["status"]="configured_unavailable"
            path.write_text(json.dumps(fixture["resources"]))
            self.assertEqual(cache.read(path,STAMP)["availability"]["configured_unavailable"],1)
        fixture["as_of"]=later
        self.assertEqual(plan(fixture)["execution_mode"],"ESCALATE")

    def test_specialized_delegation_requires_independence_and_reports_mismatch(self):
        request={"model":"fixture-worker","reasoning":"high"}
        choice=plan(route_request(task()|{"requested_worker":request,"independent_review":True}))
        self.assertEqual(choice["execution_mode"],"DELEGATE")
        mocked=MockAdapter("app_server").plan(choice,timeout_seconds=5,
                                 simulated_effective={"model":"different","reasoning":"high"})
        self.assertEqual(mocked["failure"],"unexpected_effective_settings")
        self.assertIsNone(mocked["verified_effective_worker"])

    def test_cost_comparison_requires_matched_production_and_delegation_overhead(self):
        resources=[resource("parent","existing_session","fixture-parent",["medium"]),
                   resource("worker","app_server","fixture-worker",["high"])]
        observations=[]
        for n in range(3):
            observations.append(observation(f"p{n}","parent","fixture-parent","medium"))
            observations.append(observation(f"w{n}","worker","fixture-worker","high",
                                            metrics={"duration_ms":300,"critical_defects":0}))
        fixture=route_request(resources=resources,observations=observations)
        self.assertEqual(plan(fixture)["execution_mode"],"IN_PLACE")
        fixture["delegation_overhead_ms"]=100
        self.assertEqual(plan(fixture)["execution_mode"],"DELEGATE")
        fixture["performance"]["entries"][3]["provenance"]="synthetic"
        self.assertEqual(plan(fixture)["execution_mode"],"IN_PLACE")

    def test_separation_deduplication_and_effective_attribution(self):
        prod=observation("prod","worker","fixture-worker","high")
        result=compare_performance(dict(schema=2,version="fixture",entries=[
            prod,prod,observation("synthetic","worker","fixture-worker","high",provenance="synthetic"),
            observation("mismatch","worker","fixture-worker","high",effective={"model":"other","reasoning":"high"})]))
        cohorts=result["cohorts"]
        self.assertEqual(sum(row["quality_gated_production"] for row in cohorts),1)
        self.assertEqual(sum(row["observed"] for row in cohorts),3)
        self.assertTrue(all(row["ranking"] is None for row in cohorts))


class BudgetLearning(unittest.TestCase):
    def test_budget_separates_measured_unknown_and_estimates(self):
        record=dict(schema=1,scope="package",scope_id="synthetic",measured={"input_tokens":50,"cached_input_tokens":20,
                    "uncached_input_tokens":30},stages=[dict(stage="next",provenance="matched_history",
                    estimate={"input_tokens":40})],owner_budget={"approved":True,"limits":{"input_tokens":100}},
                    escalation_reserve={"input_tokens":20},warning_percent=50,quality_gates=["independent_review"])
        result=budget_advice(record)
        self.assertEqual(result["metrics"]["input_tokens"]["margin_after_estimate_and_reserve"],-10)
        self.assertIsNone(result["metrics"]["output_tokens"]["estimated_remaining"])
        self.assertIsNone(result["monetary_estimate"])
        self.assertFalse(result["hard_enforcement"])

    def test_learning_lifecycle_deduplicates_and_requires_authority(self):
        with TemporaryDirectory() as folder:
            path=Path(folder)
            with connect(path) as db,db:
                ensure(db)
                base=dict(schema=1,evidence_key="fixture",at=STAMP,stage="candidate_observation",capability="routing",
                          expected_benefit="moderate",risk="low",validation="replay",independent_verified=False,
                          owner_authorized=False,recommendation_outcome="unobservable")
                self.assertTrue(record_evidence(db,b"local",base,NOW))
                self.assertFalse(record_evidence(db,b"local",base,NOW))
                with self.assertRaises(ValueError):
                    record_evidence(db,b"local",base|{"stage":"accepted"},NOW)
                for offset,stage in enumerate(("under_review","verified_lesson","proposed_improvement","accepted"),1):
                    later=NOW+timedelta(seconds=offset)
                    self.assertTrue(record_evidence(db,b"local",base|dict(stage=stage,at=later.isoformat(),
                       independent_verified=True,owner_authorized=stage=="accepted",
                       recommendation_outcome="accepted" if stage=="accepted" else "unobservable"),later))
                data=evaluate(db,path,NOW,NOW+timedelta(seconds=5))
                self.assertEqual(data["evolution"]["stages"]["candidate_observation"],1)
                self.assertEqual(data["evolution"]["recommendation_outcomes"],{"accepted":1})
                self.assertNotIn("evidence_key",json.dumps(data))
                self.assertFalse(data["evolution"]["automatic_policy_change"])

    def test_routing_rollout_replays_allowlisted_result_without_leaking_content(self):
        result={"execution_mode":"DELEGATE","executable":False,"requested_worker":"private-fixture"}
        event=dict(command=["python3","/fixture/plugins/cache/cro-local/cro/0.1.7/tools/cro.py",
                            "route-advice","sensitive-path.json","--controlled"],exit_code=0,
                   aggregated_output=json.dumps(result),cwd="/fixture")
        observed=cro_command(event,b"fixture",12)
        self.assertEqual(observed["invocation_class"],"controlled")
        self.assertEqual(observed["advisory_mode"],"DELEGATE")
        self.assertNotIn("sensitive-path",json.dumps(observed))
        self.assertNotIn("private-fixture",json.dumps(observed))


class PackageIntegrations(unittest.TestCase):
    def test_all_package_reference_fixtures_use_mock_adapters(self):
        data=json.loads((ROOT/"tests/fixtures/cro007/integrations.json").read_bytes())
        by_mode={"DELEGATE":"native_subagent","LOCAL":"local","IN_PLACE":"existing_session"}
        for item in data:
            with self.subTest(package=item["package"]):
                t=task()|{k:item[k] for k in ("package","task","capabilities","quality_gates")}
                t["independent_review"]=item["independent"]
                mode=item["mode"]
                options=[resource("fixture-option",by_mode[mode],
                             "fixture-parent" if mode=="IN_PLACE" else "fixture-worker" if mode=="DELEGATE" else None,
                             ["medium"] if mode!="LOCAL" else [],capabilities=t["capabilities"],
                             independent_agent=mode=="DELEGATE")]
                req=route_request(tasks=t,resources=options)
                req["capabilities"]=t["capabilities"]
                decision=plan(req)
                self.assertEqual(decision["execution_mode"],mode)
                self.assertEqual(decision["quality_gates"],item["quality_gates"])
                self.assertEqual(MockAdapter(by_mode[mode]).plan(decision,timeout_seconds=5)["status"],"planned")

    def test_local_production_evidence_can_satisfy_an_authorized_time_budget(self):
        row=resource("local","local")
        fixture=route_request(tasks=task()|{"budget":{"owner_approved":True,"max_seconds":1}},resources=[row],
                              observations=[observation(f"cpu{i}","local",None,None,requested=None,effective=None)
                                            for i in range(3)])
        result=plan(fixture)
        self.assertEqual(result["execution_mode"],"LOCAL")
        self.assertEqual(result["comparable_estimate_ms"],900)
