import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'plugins/cro/tools'))
from cro_plugin_workflow import Decision, resource_summary
from cro_active_runtime import PublicWorkerTransport
from cro_workflow_host import WorkflowTransport, public_worker


class NativeWorkflowHost(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name).resolve()
        self.binary = self.folder/'loopback'
        fixture = ROOT/'tests/fixtures/public-worker-loopback.py'
        self.binary.write_text(f'#!{sys.executable}\n'+fixture.read_text())
        self.binary.chmod(0o700)

    def dispatch(self, effort, *, allowed=True, accept=json.loads):
        decision = Decision('research',1,'public-model','model','isolated-worker',('builder',),
                            {'model':'gpt-6.2-sol','reasoning':effort})
        def authority(intent,digest):
            self.assertEqual(decision.settings,intent['settings'])
            self.assertEqual('public',intent['sensitivity'])
            return {'intent_sha256':digest,'revoked':False,'expires_at':'2099-01-01T00:00:00+00:00',
                    'allow_codex_transfer':allowed}
        return decision, public_worker(decision,workflow='fixture-run',prompt='{"delivered":"research"}',
                         authority=authority,work_root=self.folder,deadline=time()+6,cancelled=lambda:False,
                         accept=accept,clients=(self.binary,),simulated=True)

    def test_restricted_install_uses_only_scoped_native_worker_and_records_effort(self):
        with patch('cro_active_runtime.installed_restricted',return_value=True):
            for effort in ('low','high'):
                decision,result = self.dispatch(effort)
                self.assertEqual('COMPLETED',result.status,result.receipt)
                self.assertEqual('research',result.artifacts['delivered'])
                self.assertEqual(effort,result.receipt['configured']['reasoning'])
                state = {'updated_at':1,'started_at':0,'events':[{'kind':'dispatch','decision':vars(decision),'receipt':result.receipt,
                                   'seconds':0.1,'status':result.status}]}
                totals = resource_summary(state)
                self.assertEqual(1,totals['simulated_turns'])
                self.assertEqual(0,totals['native_turns'])
                self.assertEqual(0,totals['recorded_token_subtotals']['totalTokens'])

    def test_transfer_denial_and_policy_exclusion(self):
        self.assertEqual('BLOCKED',self.dispatch('medium',allowed=False)[1].status)
        self.assertEqual('BLOCKED',self.dispatch('extreme')[1].status)

    def test_workflow_uses_native_state_and_keeps_dedicated_logs(self):
        transport = object.__new__(WorkflowTransport)
        transport.workspace = self.folder
        command = transport._command(self.binary)
        self.assertFalse(any(arg.startswith('sqlite_home=') for arg in command))
        self.assertTrue(any(arg.startswith('log_dir=') for arg in command))
        self.assertTrue(any(arg.startswith('default_permissions=') for arg in command))
        legacy = object.__new__(PublicWorkerTransport)
        legacy.workspace = self.folder
        self.assertTrue(any(arg.startswith('sqlite_home=') for arg in legacy._command(self.binary)))

    def test_rejected_return_keeps_usage_and_cannot_report_domain_success(self):
        def reject(_):
            raise ValueError('invalid evidence')
        _,result = self.dispatch('medium', accept=reject)
        self.assertEqual({'rejected':'ValueError'},result.artifacts)
        self.assertEqual(16,result.receipt['usage']['totalTokens'])
