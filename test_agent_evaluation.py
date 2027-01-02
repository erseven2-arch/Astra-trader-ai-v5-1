import os, tempfile, unittest
import agent_evaluation

class ShadowOutcomeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.NamedTemporaryFile(delete=False)
        self.tmp.close()
        self.old_path=agent_evaluation.DB_PATH
        self.old_url=agent_evaluation.DATABASE_URL
        agent_evaluation.DB_PATH=self.tmp.name
        agent_evaluation.DATABASE_URL=""
    def tearDown(self):
        agent_evaluation.DB_PATH=self.old_path
        agent_evaluation.DATABASE_URL=self.old_url
        os.unlink(self.tmp.name)
    def test_assessment_is_resolved_by_paper_outcome(self):
        agent_evaluation.record("BTCUSDT","paper_candidate",7)
        agent_evaluation.resolve("BTCUSDT",12.5,"TAKE_PROFIT")
        result=agent_evaluation.summary()
        self.assertEqual(result["sample_size"],1)
        self.assertEqual(result["resolved_count"],1)
        self.assertEqual(result["agent_approved_count"],1)
        self.assertEqual(result["resolved_net_pnl_tl"],12.5)
    def test_unmatched_outcome_does_not_create_assessment(self):
        agent_evaluation.resolve("ETHUSDT",-3,"STOP_LOSS")
        result=agent_evaluation.summary()
        self.assertEqual(result["sample_size"],0)
        self.assertEqual(result["resolved_count"],0)

if __name__=="__main__":
    unittest.main()
