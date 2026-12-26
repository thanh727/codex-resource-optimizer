from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"plugins/cro/tools"),str(ROOT/"scripts")]
from cro_advisory import checkpoint, context_advice
from cro_companion import publish_companion, report as companion
from cro_context import context_summary, reported_snapshot
from cro_invocations import classify, invocation_summary
from cro_learning import evaluate, publish_learning
from cro_observe_ingest import project_event
from cro_observe_report import daily, publish
from cro_observe_store import ZONE, connect, insert, insert_cro, set_setting, setting
from cro_routing import allocate, evidence_exchange, MockAdapter
import observe_macos as installer
from cro_version import VERSION

AT=datetime(2026,12,18,3,tzinfo=ZONE)
DAY=AT.date()


def invocation(**kw):
    return dict(command="json-select",view="projection",exit=0,source_bytes=20000,output_bytes=400,
                output_cap=4096,evidence="rollout_cli",invocation_version="0.1.5",collector_version="0.1.5") | kw


class Reports(unittest.TestCase):
    def test_four_tagged_calls_identical_across_three_surfaces(self):
        with TemporaryDirectory() as folder:
            state=Path(folder)
            (state/"cro-first-review").mkdir()
            (state/"cro-first-review/tracking.json").write_text('{"activation":"2026-12-17T12:00:00+07:00"}')
            with connect(state) as db,db:
                for i in range(4):
                    identity=f"control-{i}"
                    insert_cro(db,identity,AT,"session","project",invocation(invocation_class="controlled"))
                    # Corroboration of the same tool call merges in place.
                    insert_cro(db,identity,AT,"session","project",invocation(evidence="direct",invocation_class="controlled"))
                insert_cro(db,"unknown",AT,"session","project",invocation(exit=2, diagnostic="output_limit"))
                n=daily(db,DAY.isoformat())["cro"]["classification"]
                l=evaluate(db,state,AT,AT+timedelta(seconds=1))["cumulative"]["invocations"]
                c=companion(db,state,DAY)["phases"]["post_policy"]["invocations"]
                self.assertEqual(n,l)
                self.assertEqual(l,c)
                self.assertEqual((n["routine"],n["controlled"],n["controlled_successes"],n["unknown"],n["diagnostic"]),
                                 (0,4,4,1,1))

    def test_published_legacy_reports_are_preserved(self):
        with TemporaryDirectory() as folder:
            state=Path(folder)
            historic={"day":DAY.isoformat(),"report_processor_version":"0.1.5"}
            old=json.dumps(historic).encode()
            for name in ("reports","reports/learning","cro-first-review/daily"):
                directory=state/name
                directory.mkdir(parents=True,mode=0o700,exist_ok=True)
                directory.chmod(0o700)
                directory.parent.chmod(0o700)
                (directory/f"{DAY}.json").write_bytes(old)
            from cro_learning import learning
            with connect(state) as db:
                publish(state,daily(db,DAY.isoformat()))
                publish_learning(state,learning(db,state,DAY))
                publish_companion(state,companion(db,state,DAY))
            for name in ("reports","reports/learning","cro-first-review/daily"):
                self.assertEqual((state/name/f"{DAY}.json").read_bytes(),old)
                self.assertTrue((state/name/VERSION/f"{DAY}.json").exists())

    def test_conflicting_class_is_not_silently_counted_as_routine(self):
        self.assertEqual(classify(invocation()),("unknown","success","legacy_unclassified"))
        self.assertEqual(classify(invocation(invocation_class="routine"),"known","known")[0],"controlled")
        self.assertEqual(classify(invocation(invocation_class="routine",exit=2))[:2],("routine","diagnostic"))
        self.assertEqual(invocation_summary([{"data":invocation(command="read_receipt")}])["covered"],0)

    def test_adoption_eligibility_and_version_boundary_do_not_invent_a_miss(self):
        with TemporaryDirectory() as folder:
            state=Path(folder)
            root=state/"cro-first-review"
            (root/"reviews").mkdir(parents=True)
            earlier=AT-timedelta(hours=1)
            (root/"tracking.json").write_text(json.dumps({"activation":earlier.isoformat()}))
            (root/"reviews/case.json").write_text(json.dumps({"events":[
                {"at":AT.isoformat(),"observed_event_key":"large","eligibility":"verified_miss",
                 "policy_loaded_verified":True,"eligible_nonuse_verified":False,
                 "equivalent_evidence_comparison":{"byte_difference":50}}
            ]}))
            with connect(state) as db,db:
                set_setting(db,"deployment_history",[{"version":"0.1.5","at":earlier.isoformat()}])
                set_setting(db,"deployment_attempts",[{"at":AT.isoformat(),"candidate":"0.1.6","phase":"collector_startup_pending"}])
                insert(db,"policy",earlier,"sid","pid",None,"policy",{})
                insert(db,"large",AT,"sid","pid","turn","tool",dict(operation="ref",status="success",output_bytes=65536))
                got=evaluate(db,state,earlier,AT+timedelta(seconds=1))
            self.assertEqual(got["cumulative"]["adoption"]["verified_policy_misses"],0)
            self.assertIsNone(got["cumulative"]["adoption"]["eligible_opportunities"])
            self.assertEqual(set(got["deployment_rollup"]),{"0.1.5"})
            self.assertEqual(got["deployment_attempts"][0]["phase"],"collector_startup_pending")


class Context(unittest.TestCase):
    def test_replay_27_markers_and_deduplicate_separate_auxiliary_item(self):
        def marker(i):
            return dict(identity=f"marker-{i}",session=f"sid-{i%23}",turn="turn",at=AT+timedelta(seconds=i),
                        kind="compaction",data={"native_item":f"item-{i}","runtime":"0.166.0"})
        items=[marker(i) for i in range(27)]
        shapes=items+items[:2]+[marker(0)|{"kind":"compaction_item","identity":"aux"}]
        summary=context_summary(shapes)
        self.assertEqual((summary["markers"],summary["sessions"],summary["joined_items"]),(27,23,1))
        self.assertIsNone(summary["active_context_tokens"])
        self.assertIsNone(summary["compaction_usage"])

    def test_capture_bound_reread_does_not_establish_waste_or_active_context(self):
        first=dict(identity="read",session="sid",turn="prior",at=AT,kind="tool",
                   data=dict(operation="same",status="success",output_bytes=65536,capture_bound=True))
        marker=first|dict(identity="compact",kind="compaction",at=AT+timedelta(seconds=1),data={})
        follow=first|dict(identity="after",at=AT+timedelta(seconds=2))
        facts=context_summary([first,marker,follow])
        self.assertEqual(facts["repeated_signatures_30min"],1)
        self.assertEqual(facts["repeated_signatures_capture_bound"],1)
        self.assertIsNone(facts["reread_causality"])
        self.assertEqual(reported_snapshot({"info":{"model_context_window":50000,"total_token_usage":{}}})["reported_limit"],50000)
        self.assertIsNone(reported_snapshot({"info":{"model_context_window":True}}))
        self.assertIsNone(reported_snapshot({"info":[1]}))

    def test_native_marker_drops_replacement_history_and_unverified_trigger(self):
        event={"type":"compacted","payload":{"window_id":"w","message":"secret","replacement_history":["secret"],"trigger":"auto"}}
        kind,_,data=project_event(event,{"context_turn":"turn","runtime":"0.166.0"},b"fixture","sid","unknown")
        self.assertEqual(kind,"compaction")
        self.assertNotIn("secret",json.dumps(data))
        self.assertNotIn("trigger",data)

    def test_checkpoint_recoverability_and_safe_boundary_advice(self):
        with TemporaryDirectory() as name:
            root=Path(name)
            src=root/"data"
            src.write_text("durable evidence")
            from cro_advisory import CHECKPOINT_FIELDS
            cp={k:[] for k in CHECKPOINT_FIELDS}|{"schema":1,"objective":"Complete report",
                  "artifacts":[{"path":"data","sha256":hashlib.sha256(src.read_bytes()).hexdigest()}],
                  "acceptance_criteria":["Verify original evidence"]}
            self.assertTrue(checkpoint(cp,root)["recoverable"])
            src.write_text("changed")
            self.assertFalse(checkpoint(cp,root)["recoverable"])
            cp["artifacts"][0]["path"]="../outside"
            with self.assertRaises(ValueError):
                checkpoint(cp,root)
        facts=dict(schema=1,active_context=100,effective_limit=150,recent_context_growth=10,prior_compactions=1,
                   conservative_uncached_input_avoided=50,compaction_token_cost=10,reread_and_rework_tokens=10,
                   cache_loss_tokens=10,measurement_basis="active_context_runtime",quality_at_risk=False,
                   work_remaining=True,safe_phase_boundary=True,checkpoint_recoverable=True,evidence_preserved=True)
        self.assertEqual(context_advice(facts)["decision"],"consider_native_compaction")
        self.assertFalse(context_advice(facts)["automatic_compaction"])
        self.assertEqual(context_advice(facts|{"active_context":None})["decision"],"insufficient_evidence")
        self.assertEqual(context_advice(facts|{"safe_phase_boundary":False})["decision"],"continue_current_context")


def route_fixture(surface="desktop"):
    task=dict(schema=1,package="example",task="peer-review",complexity="high",risk="high",
              independent_review=True,sensitivity="internal",budget=None,preserve_output_detail=True,
              allow_fallback=False,allow_escalation=True,capabilities=["independent_review"],
              input_modalities=["text"],output_modalities=["text"],tools=[],quality_gates=["evidence-review"],
              environments=["owner-local"],initiator=surface,parent={"model":"fixture-parent","reasoning":"medium"},
              requested_worker={"model":"fixture-worker","reasoning":"high"})
    capability=dict(schema=1,kind="capability",version="1",entries=[{"id":"independent_review"}])
    entry=dict(id="worker",execution="app_server",environment="owner-local",
               capabilities=["independent_review"],input_modalities=["text"],output_modalities=["text"],
               tools=[],sensitivities=["internal"],efforts=["high"],required_effort="high",model="fixture-worker",
               account_access=True,configured_permission=True,independent_review=True,evidence="installed_schema",runtime="fixture-1")
    models=dict(schema=1,kind="model",version="2",entries=[entry])
    perf=dict(schema=1,kind="performance",version="1",entries=[])
    return task,capability,models,perf


class Routing(unittest.TestCase):
    def test_desktop_parent_and_cli_produce_same_worker_plan(self):
        desktop=allocate(*route_fixture())
        cli=allocate(*route_fixture("cli"))
        self.assertEqual(desktop.pop("initiator"),"desktop")
        self.assertEqual(cli.pop("initiator"),"cli")
        self.assertEqual(desktop,cli)
        self.assertEqual(desktop["execution_mode"],"DELEGATE")
        self.assertFalse(desktop["parent_settings_change"])
        self.assertIsNone(desktop["verified_effective_worker"])
        self.assertEqual(desktop["parent"]["model"],"fixture-parent")
        self.assertEqual(desktop["requested_worker"]["model"],"fixture-worker")
        self.assertEqual(desktop["quality_gates"],["evidence-review"])
        adapter=MockAdapter("app_server")
        blocked=adapter.plan(desktop,timeout_seconds=5,simulated_effective={"model":"wrong","reasoning":"high"})
        self.assertEqual(blocked["failure"],"unexpected_effective_settings")
        matched=adapter.plan(desktop,timeout_seconds=5,simulated_effective=desktop["requested_worker"])
        self.assertEqual(matched["simulated_attribution"],"matched")
        self.assertIsNone(matched["verified_effective_worker"])
        self.assertEqual(adapter.plan(desktop,timeout_seconds=5,cancelled=True)["status"],"cancelled")

    def test_unknown_access_or_invalid_effort_escalates_and_preserves_reviewer(self):
        task,cap,models,perf=route_fixture()
        for change in ({"account_access":None},{"efforts":["low"]},{"independent_review":False},
                       {"required_effort":None},{"model":"unauthorized-fallback"}):
            options=models|{"entries":[models["entries"][0]|change]}
            r=allocate(task,cap,options,perf)
            self.assertEqual(r["execution_mode"],"ESCALATE")
            self.assertIsNone(r["selected_execution"])
            self.assertTrue(r["independent_review_required"])
        with self.assertRaises(ValueError):
            allocate(task|{"preserve_output_detail":False},cap,models,perf)
        with self.assertRaises(ValueError):
            allocate(task,cap,models|{"version":None},perf)

    def test_other_modes_and_budget_quality_gate(self):
        task,cap,models,perf=route_fixture()
        task|={"independent_review":False,"requested_worker":None}
        model=models["entries"][0]
        task["parent"]={"model":model["model"],"reasoning":model["required_effort"]}
        self.assertEqual(allocate(task,cap,models,perf)["execution_mode"],"IN_PLACE")
        local=model|{"id":"local","execution":"local","model":None,"required_effort":None}
        models|={"entries":[model,local]}
        self.assertEqual(allocate(task,cap,models,perf)["execution_mode"],"LOCAL")
        self.assertEqual(allocate(task|{"budget":{"owner_approved":True,"max_seconds":1}},cap,models,perf)
                         ["execution_mode"],"ESCALATE")

    def test_cee_requires_verified_evidence_for_confirmation(self):
        envelope=dict(schema=1,stage="confirmed",evidence_ref="lesson-cap",policy_version="r1",verified=False)
        with self.assertRaises(ValueError): evidence_exchange(envelope)
        self.assertFalse(evidence_exchange(envelope|{"verified":True})["automatic_policy_change"])


class Deployment(unittest.TestCase):
    def setUp(self):
        temp=TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root=Path(temp.name)
        self.state=root/"observe"
        self.state.mkdir(mode=0o700)
        self.home=root/"codex"
        self.home.mkdir()
        self.previous=root/"previous"
        (self.previous/".agents/plugins").mkdir(parents=True)
        (self.previous/".agents/plugins/marketplace.json").write_text("{}")
        (self.previous/"plugins/cro/tools").mkdir(parents=True)
        (self.previous/"plugins/cro/tools/cro_observe.py").write_text("# synthetic baseline")
        self.cache=self.home/"plugins/cache/cro-local/cro"
        shutil.copytree(self.previous/"plugins/cro",self.cache/installer.PREVIOUS_VERSION)
        self.agent=root/"observe.plist"
        self.agent.write_bytes(installer.plist(sys.executable,self.cache/installer.PREVIOUS_VERSION/"tools/cro_observe.py",self.state,self.home))
        self.old=dict(version=installer.PREVIOUS_VERSION,agent=str(self.agent),codex_home=str(self.home),
                      candidate_marketplace=str(self.previous),launcher=False)
        (self.state/"deployment.json").write_text(json.dumps(self.old))
        (self.state/"enabled").touch()
        (self.home/"AGENTS.md").write_bytes(installer.BLOCK)
        (self.home/"config.toml").write_text('model="fixture-parent"\n')
        with connect(self.state) as db,db:
            insert(db,"prior",AT,"sid","pid",None,"compaction",{})
        for name, replacement in (("switch_market",self.switch),("codex",lambda *args: "cro-local")):
            mock=patch.object(installer,name,replacement)
            mock.start()
            self.addCleanup(mock.stop)

    def switch(self,path,home,**_):
        if path==ROOT:
            target=self.cache/VERSION
            if not target.exists():
                shutil.copytree(ROOT/"plugins/cro",target)
            return "installed, enabled "+VERSION
        return "installed, enabled "+installer.PREVIOUS_VERSION

    def assert_restored(self):
        self.assertEqual(json.loads((self.state/"deployment.json").read_bytes())["version"],installer.PREVIOUS_VERSION)
        self.assertTrue((self.state/"enabled").is_file())
        self.assertFalse((self.state/installer.PLAN).exists())
        with connect(self.state) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0],1)
            self.assertEqual(setting(db,"deployment_attempts")[-1]["phase"],"rollback_verified")
            self.assertFalse(any(row["version"]==VERSION for row in setting(db,"deployment_history",[])))

    def test_bootstrap_failure_rolls_back_preserving_sqlite(self):
        real=installer.enable
        def enable(state):
            if json.loads((state/"deployment.json").read_bytes())["version"]==VERSION:
                raise subprocess.CalledProcessError(5,"launchctl")
            return real(state)
        with patch.object(installer,"enable",enable):
            with self.assertRaises(subprocess.CalledProcessError):
                installer.upgrade(self.state,self.previous)
        self.assert_restored()

    def test_migration_failure_rolls_back(self):
        with patch.object(installer,"verify_database",side_effect=sqlite3.DatabaseError("fixture")):
            with self.assertRaises(sqlite3.DatabaseError):
                installer.upgrade(self.state,self.previous)
        self.assert_restored()

    def test_pending_and_startup_failure_require_rollback(self):
        installer.upgrade(self.state,self.previous)
        with self.assertRaises(ValueError):
            installer.upgrade(self.state,self.previous)
        with self.assertRaises(ValueError):
            installer.activate(self.state)
        installer.rollback(self.state)
        self.assert_restored()

    def test_activation_is_only_version_boundary_and_uses_current_collector(self):
        result=installer.upgrade(self.state,self.previous)
        with connect(self.state) as db,db:
            self.assertIsNone(setting(db,"deployment_history"))
            set_setting(db,"last_scan",dict(status="ok",collector_version=VERSION,file_failures=0,
                                            rejected_lines=0,last_tick=result["pending_since"]))
        active=installer.activate(self.state)
        self.assertEqual(active["phase"],"active")
        with connect(self.state) as db:
            history=setting(db,"deployment_history")
            self.assertEqual(history,[history[0]])
            self.assertEqual(history[0]["at"],active["activation_verified_at"])
