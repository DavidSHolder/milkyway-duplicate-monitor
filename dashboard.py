"""Local desktop viewer and optional collector for a single computer."""
import argparse
import os
import sys
import threading
import time
from pathlib import Path
from queue import Empty, Queue
from contextlib import contextmanager

from monitor_pkg.overview import overview, share, breakdown
from monitor_pkg.boinc_reader import detect_default_boinc_dir
from monitor_pkg.collector import PassiveCollector

ROOT = Path(__file__).resolve().parent
LOCAL = ROOT / "data" / "local.sqlite"
BG, PANEL, INK, MUTED, MINT, BLUE = "#101722", "#192535", "#eef3fb", "#aec0d5", "#68e0bc", "#9ac5ff"

def stamp(t):
    return time.strftime("%d %b %H:%M:%S", time.localtime(t)) if t else "-"

@contextmanager
def single_writer(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a+b") as lock:
        try:
            lock.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Another dashboard may already be monitoring this folder.") from exc
        yield

class Dashboard:
    def __init__(self, root, view=None, boinc=None):
        self.root = root
        self.path = Path(view).resolve() if view else LOCAL
        self.external = bool(view)
        self.boinc = boinc or detect_default_boinc_dir()
        self.data = self.worker = None
        self.graph = None
        self.messages = Queue()
        self.stopping = threading.Event()
        self.closing = False
        self.notice = ""
        self.reading = False
        self.refresh_at = 0
        self.font = "Segoe UI" if os.name == "nt" else "DejaVu Sans"
        root.configure(bg=BG)
        root.title("MilkyWay@home  /  Duplicate monitor")
        root.protocol("WM_DELETE_WINDOW", self.close)
        self.scale = max(1, root.winfo_fpixels("1i")/96)
        root.geometry(f"{min(root.winfo_screenwidth()-40,int(1030*self.scale))}x{min(root.winfo_screenheight()-80,int(690*self.scale))}")
        root.minsize(820,570)
        style = ttk.Style(root)
        style.theme_use("clam")
        style.configure("Treeview",background=PANEL,fieldbackground=PANEL,foreground=INK,
                        rowheight=int(29*self.scale),borderwidth=0,font=(self.font,10))
        style.configure("Treeview.Heading",background="#243449",foreground=INK,
                        font=(self.font,9,"bold"),relief="flat",padding=5)
        style.map("Treeview.Heading",background=[("active","#30435c")])
        style.map("Treeview",background=[("selected","#345778")],foreground=[("selected","white")])
        top = self.row(14)
        self.label(top, "MilkyWay@home    /    Duplicate monitor", 15, INK, True).pack(side="left")
        self.save_btn = self.button(top, "Share summary", self.preview, MINT)
        self.plot_btn = self.button(top, "Timeline", self.open_graph, BLUE)
        self.plot_btn.configure(state="disabled")
        self.button(top, "Refresh", self.refresh)
        if not self.external:
            self.toggle = self.button(top,"Start monitoring", self.control, BLUE)
        self.status = self.label(root,"",10,MINT)
        self.status.pack(anchor="w",padx=22,pady=(6,12))
        cards = self.row()
        self.values = []
        for i, caption in enumerate(["Classified WUs","Extra copies","Repeat rate","Largest group"]):
            cards.columnconfigure(i,weight=1,uniform="card")
            card = tk.Frame(cards,bg=PANEL,padx=15,pady=8)
            card.grid(row=0,column=i,sticky="ew",padx=(0 if i==0 else 5,0 if i==3 else 5))
            self.label(card,caption,10,MUTED).pack(anchor="w")
            val = self.label(card,"-",20,MINT if i==2 else INK,True)
            val.pack(anchor="w")
            self.values.append(val)
        self.section("Workloads", "Matches at launch against prior successful finishes of the same type")
        self.table = self.grid(["Workload","WUs","Repeats","Rate","Starts","Last 50","Last 500","All prior"],
                               [212,90,90,96,88,87,91,89],5)
        self.section("Repeated inputs","Double-click a group to inspect its WUs locally")
        foot = tk.Frame(root,bg=BG)
        foot.pack(side="bottom",fill="x",padx=22,pady=12)
        self.footer = self.label(foot,"",9,MUTED)
        self.footer.pack(anchor="w")
        self.groups = self.grid(["Workload","Copies","First received","Last received","Local successes"],
                                [220,95,180,180,160],5,True)
        self.groups.bind("<Double-1>", self.detail)
        self.groups.bind("<Return>", self.detail)
        self.save_btn.configure(state="disabled")
        self.tick()

    def label(self,frame,text,size=10,color=INK,bold=False):
        return tk.Label(frame,text=text,bg=frame["bg"],fg=color,font=(self.font,size,"bold" if bold else "normal"),
                        anchor="w",bd=0,padx=0,pady=0)

    def row(self,top=0):
        frame=tk.Frame(self.root,bg=BG)
        frame.pack(fill="x",padx=22,pady=(top,0))
        return frame

    def section(self,title,note):
        frame=self.row()
        self.label(frame,title,11,INK,True).pack(side="left",pady=(13,6))
        self.label(frame,note,9,MUTED).pack(side="right",pady=(13,6))

    def button(self,frame,title,action,color="#354966"):
        btn=tk.Button(frame,text=title,command=action,bg=color,fg=BG if color in (BLUE,MINT) else INK,
                      font=(self.font,10,"bold"),padx=12,pady=6,relief="flat",cursor="hand2",
                      activebackground="#d1e7ff",activeforeground=BG)
        btn.pack(side="right",padx=(8,0))
        return btn

    def grid(self, headings, widths, height, expand=False):
        frame=tk.Frame(self.root,bg=PANEL)
        frame.pack(fill="both" if expand else "x",expand=expand,padx=22)
        table=ttk.Treeview(frame,columns=headings,show="headings",height=height,selectmode="browse")
        for i,(h,w) in enumerate(zip(headings,widths)):
            anchor="w" if not i else "center"
            table.heading(h,text=h,anchor=anchor)
            table.column(h,width=int(w*self.scale),anchor=anchor,minwidth=66)
        if expand:
            bar=ttk.Scrollbar(frame,orient="vertical",command=table.yview)
            bar.pack(side="right",fill="y")
            table.config(yscrollcommand=bar.set)
        table.tag_configure("total",foreground=MINT,background="#203444")
        table.pack(fill="both",expand=True)
        return table

    def render(self,d):
        self.data=d
        t=d["total"]
        for val,text in zip(self.values,[f"{t.wus:,}",f"{t.repeats:,}",t.rate,f"{max(t.inputs.values(),default=0):,}"]):
            val.config(text=text)
        self.table.delete(*self.table.get_children())
        rows=list(breakdown(d))
        for family,c in rows:
            self.table.insert("","end",values=(family,f"{c.wus:,}",f"{c.repeats:,}",c.rate,
                f"{c.starts:,}",f"{c.last50:,}",f"{c.last500:,}",f"{c.prior:,}"),tags=("total",) if c is t else ())
        self.table.config(height=max(2,len(rows)))
        pos=self.groups.yview()[0]
        self.groups.delete(*self.groups.get_children())
        for i,group in enumerate(d["groups"]):
            self.groups.insert("","end",iid=str(i),values=(group[0][0],len(group),stamp(group[0][3]),
                             stamp(group[-1][3]),sum(x[4]=="success" for x in group)))
        self.groups.yview_moveto(pos)
        sessions=d["sessions"]
        self.footer.config(text=f"{len(d['groups'])} repeat groups    |    {d['excluded']} unclassified WUs excluded    |    "
            f"{len(sessions)} sessions    |    {sum(s[4] for s in sessions)} XML errors    |    No results reused")
        self.save_btn.config(state="normal" if t.wus else "disabled")
        self.plot_btn.config(state="normal" if t.wus else "disabled")
        if self.graph and self.graph.win.winfo_exists():
            self.graph.render(d)

    def open_graph(self):
        from monitor_pkg.graph_window import GraphWindow
        if not self.graph or not self.graph.win.winfo_exists():
            self.graph = GraphWindow(self.root,self.font)
        self.graph.render(self.data)
        self.graph.win.deiconify()
        self.graph.win.lift()

    def show_text(self,title,body,public=False):
        win=tk.Toplevel(self.root,bg=BG)
        win.title(title)
        win.transient(self.root)
        note="Only aggregate counts are included. Review before sharing." if public else "Local task details. Keep these private."
        self.label(win,note,11,MINT,True).pack(anchor="w",padx=16,pady=12)
        box=tk.Text(win,bg=PANEL,fg=INK,wrap="word",width=88,height=20,padx=14,pady=10,
                    font=(self.font,10),relief="flat")
        box.insert("1.0",body)
        box.configure(state="disabled")
        bar=ttk.Scrollbar(win,command=box.yview)
        box.config(yscrollcommand=bar.set)
        bottom=tk.Frame(win,bg=BG)
        bottom.pack(side="bottom",fill="x",padx=12,pady=12)
        self.button(bottom,"Close",win.destroy)
        if public:
            def save():
                dest=ROOT / "share-summary.txt"
                try:
                    dest.write_text(body,encoding="utf-8")
                    messagebox.showinfo("Saved summary",str(dest),parent=win)
                except OSError as err:
                    messagebox.showerror("Could not save",str(err),parent=win)
            self.button(bottom,"Save share-summary.txt",save,MINT)
        bar.pack(side="right",fill="y")
        box.pack(fill="both",expand=True)

    def detail(self,event):
        item=self.groups.identify_row(event.y) if event.keysym!="Return" else self.groups.focus()
        if not item:return
        g=self.data["groups"][int(item)]
        self.show_text(f"{g[0][0]}  /  {len(g)} copies","\n\n".join(
            f"{wu}\n{stamp(ts)}    |    Seed {seed}    |    {outcome}" for _,wu,seed,ts,outcome in g))

    def preview(self):
        self.show_text("Share summary",share(self.data),True)

    def refresh(self):
        if self.reading:return
        self.refresh_at=time.monotonic()+15
        if not self.path.exists():
            if self.external:self.notice="No database at the selected location."
            return
        self.reading=True
        def read():
            try:self.messages.put(("data",overview(self.path)))
            except Exception as exc:self.messages.put(("readerror",str(exc)))
        threading.Thread(target=read,daemon=True).start()

    def control(self):
        if self.external:return
        if self.worker:
            self.stopping.set()
            self.toggle.config(state="disabled",text="Stopping...")
            return
        if not (self.boinc/"client_state.xml").is_file():
            folder=filedialog.askdirectory(title="Choose the BOINC data folder containing client_state.xml")
            if not folder:return
            self.boinc=Path(folder)
        base=self.boinc.resolve()
        if base in [ROOT,*ROOT.parents] or not (base/"client_state.xml").is_file():
            messagebox.showerror("Check the data folder","Choose the folder containing client_state.xml. Extract this monitor outside BOINC.")
            return
        self.stopping.clear()
        self.notice=""
        def report(i,summary):
            self.messages.put(("poll",summary.error_message or ""))
        def collect():
            try:
                with single_writer(self.path):
                    PassiveCollector(base,self.path,"local",peek_slot_stderr=False).run_watch(
                        interval_sec=10,on_poll=report,stop_event=self.stopping)
            except Exception as err:self.messages.put(("error",str(err)))
            finally:self.messages.put(("ended",None))
        self.worker=threading.Thread(target=collect)
        self.toggle.config(text="Stop monitoring")
        self.worker.start()

    def close(self):
        if self.worker:
            if not messagebox.askyesno("Stop monitoring?","Closing stops this collector. Minimise to keep recording. Stop and close?"):return
            self.closing=True
            self.stopping.set()
            self.toggle.config(state="disabled",text="Stopping...")
        else:self.root.destroy()

    def tick(self):
        try:
            while True:
                event,value=self.messages.get_nowait()
                if event=="ended":
                    self.worker=None
                    if self.closing:
                        self.root.destroy()
                        return
                    self.toggle.config(state="normal",text="Start monitoring")
                    self.refresh_at=0
                elif event=="error":
                    self.notice=value
                    messagebox.showerror("Monitor stopped",value)
                elif event=="poll":
                    self.notice=value
                    if not self.data:self.refresh_at=0
                elif event in ("data","readerror"):
                    self.reading=False
                    if event=="data":
                        self.render(value)
                        self.read_error=""
                    else:self.read_error=value
        except Empty:pass
        if time.monotonic()>=self.refresh_at:self.refresh()
        sessions=self.data["sessions"] if self.data else []
        message="View only" if self.external else ("Monitoring" if self.worker else "Stopped  /  Click Start monitoring to collect WUs")
        stale=False
        if sessions:
            _,end,period,polls,errors=sessions[-1]
            stale=time.time()-end>max(60,4*(period or 10))
            message+=f"    |    Last poll {stamp(end)}    |    {polls:,} polls this session"
            if stale and (self.external or self.worker):message+="    |    No recent polls"
        warning=self.notice or getattr(self,"read_error","")
        self.status.configure(text=warning or message,fg="#ffc37b" if warning or stale else MINT)
        self.root.after(400,self.tick)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--view",type=Path,help="Read an existing single-PC database, without collecting")
    parser.add_argument("--boinc-dir",type=Path)
    parser.add_argument("--summary",type=Path,help="Print aggregate figures without a desktop")
    args=parser.parse_args()
    if args.summary:
        print(share(overview(args.summary)))
        sys.exit()
    try:
        import tkinter as tk
        from tkinter import ttk, filedialog, messagebox
    except ImportError:
        sys.exit("Python needs Tk for the dashboard. See README.md for command-line use.")
    root=tk.Tk()
    Dashboard(root,args.view,args.boinc_dir)
    root.mainloop()
