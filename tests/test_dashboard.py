import tempfile
import threading
import time
import unittest
import sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from test_duplicate_monitor import SyntheticBoincDir, _snapshot_dir_state
import dashboard
from monitor_pkg.collector import PassiveCollector
from monitor_pkg.overview import share, overview
from monitor_pkg.constants import REVIEWED_FIXED_SEED_LUA

class DashboardTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db=Path(tmp.name)/"data"/"sample.sqlite"
        self.fake=SyntheticBoincDir(Path(tmp.name)/"BOINC")
        b=self.fake
        self.digest=b.write_project_file("Private-Script.lua",b"test")
        b.write_project_file("test.hist",b"hist")
        now=int(time.time())-8000
        tasks=[]
        wus=[]
        events=[]
        jobs=[]
        for i in range(54):
            wu=f"de_nbody_private_wu_{i}"
            task=wu+"_0"
            ts=now+60*i
            seed=i+1000000
            param=0 if i in (52,53) else i
            wus.append(dict(name=wu,command_line=f"-f nbody_parameters.lua -h histogram.txt --seed {seed} -np 1 -p {param}",
                            files=[("nbody_parameters.lua","Private-Script.lua"),("histogram.txt","test.hist")]))
            tasks.append(dict(name=task,wu_name=wu,received_time=ts))
            events.extend([(ts,"Starting task "+task),(ts+10,"Computation for task "+task+" finished")])
            jobs.append(dict(task_name=task,finish_ts=ts+10))
        tasks.append(dict(tasks[0],name=wus[0]["name"]+"_1"))
        b.write_client_state(wus,tasks)
        b.append_stdoutdae(events)
        b.append_job_log(jobs)
        self.before=_snapshot_dir_state(b.root)

    def test_replay_restart_and_replica(self):
        with patch.dict(REVIEWED_FIXED_SEED_LUA,{self.digest:("v1.96 Erkal","34086709")}):
            for _ in range(2):
                PassiveCollector(self.fake.root,self.db,"PRIVATE_HOST").run_watch(max_polls=1,quiet=True)
                d=overview(self.db)
                t=d["total"]
                self.assertEqual((t.wus,t.repeats,t.starts,t.last50,t.last500,t.prior),(54,2,54,1,2,2))
                self.assertEqual(len(d["groups"][0]),3)
                self.assertNotIn("private",share(d).lower())
        self.assertEqual(self.before,_snapshot_dir_state(self.fake.root))

    def test_no_user_strings_in_summary(self):
        PassiveCollector(self.fake.root,self.db,"PRIVATE_HOST").run_snapshot()
        summary=share(overview(self.db))
        self.assertIn("Other",summary)
        for secret in ["private","1000000","test.hist","secret","boinc","de_nbody","--seed"]:
            self.assertNotIn(secret,summary.lower())

    def test_arrival_timeline(self):
        from monitor_pkg.timeline import bins, chart, save_svg
        import xml.etree.ElementTree as ET
        t = int(time.time())//3600*3600
        data = dict(sessions=[(t,t+3600),(t+7200,t+10800)],
                    arrivals=[(t,"v1.96 Erkal",False),(t+3700,"v1.96 Erkal",True),
                              (t+7400,"v1.96 Erkal",True),(t+7400,"v1.96 Core 110k",False)])
        *_,counts,received,labels,gaps = bins(data)
        self.assertEqual(received,[1,1,2])
        self.assertEqual([sum(c.values()) for c in counts],[0,1,1])
        self.assertEqual(gaps,[(t+3600,t+7200)])
        self.assertEqual(bins(data,hours=1)[5]["v1.96 Erkal"],1)
        self.assertEqual(sum(bins(data,family="v1.96 Core 110k")[4]),1)
        out = self.db.parent.parent/"test.svg"
        save_svg(out,*chart(data))
        ET.parse(out)
        self.assertIn("50.0%",out.read_text(encoding="utf-8"))

    def test_concurrent_lock(self):
        with dashboard.single_writer(self.db):
            with self.assertRaises(RuntimeError):
                with dashboard.single_writer(self.db):pass
        with dashboard.single_writer(self.db):pass

    def test_gui_start_stop_and_view(self):
        try:
            import tkinter as tk
            from tkinter import ttk, messagebox, filedialog
        except ImportError:self.skipTest("No Tk")
        try:root=tk.Tk()
        except tk.TclError:self.skipTest("No desktop")
        root.withdraw()
        self.addCleanup(root.destroy)
        def wait_for(fn):
            end=time.monotonic()+8
            while not fn() and time.monotonic()<end:
                root.update()
                time.sleep(0.03)
            self.assertTrue(fn())
        with patch.multiple(dashboard,create=True,tk=tk,ttk=ttk,messagebox=messagebox,filedialog=filedialog,
                            ROOT=self.db.parent.parent,LOCAL=self.db):
            app=dashboard.Dashboard(root,boinc=self.fake.root)
            app.control()
            try:
                wait_for(lambda: app.data and app.data["total"].wus==54)
                self.assertEqual(app.values[0].cget("text"),"54")
                app.open_graph()
                app.graph.win.withdraw()
                root.update()
                self.assertTrue(app.graph.tips)
                self.assertIn("54 classified",str(app.graph.ops))
                app.graph.win.destroy()
                app.preview()
                root.update()
                self.assertFalse((dashboard.ROOT/"share-summary.txt").exists())
            finally:
                app.control()
                wait_for(lambda: app.worker is None)
            reader=dashboard.Dashboard(root,self.db)
            reader.control()
            self.assertIsNone(reader.worker)
            wait_for(lambda: reader.data is not None)
            self.assertEqual(len(reader.data["sessions"]),1)
            self.assertEqual(self.before,_snapshot_dir_state(self.fake.root))
