"""Interactive arrival chart for the local dashboard."""
from tkinter import Canvas, Frame, Label, Toplevel, Button, ttk, filedialog, messagebox
from .timeline import BG, INK, MUTED, LEFT, RIGHT, TOP, BOTTOM, W, H, chart, save_svg

class GraphWindow:
    def __init__(self, parent, font):
        self.win = Toplevel(parent)
        self.win.title("Duplicate arrivals  /  Local time")
        self.win.geometry(f"{min(1240,parent.winfo_screenwidth()-60)}x{min(850,parent.winfo_screenheight()-100)}")
        self.win.minsize(810,555)
        self.win.configure(bg=BG)
        self.font = font
        self.data = None
        controls = Frame(self.win,bg=BG)
        controls.pack(fill="x",padx=20,pady=(12,0))
        self.workload = ttk.Combobox(controls,state="readonly",width=25)
        self.workload.pack(side="left")
        self.span = ttk.Combobox(controls,state="readonly",width=16,values=("All history","Last 24 hours","Last 7 days"))
        self.span.current(0)
        self.span.pack(side="left",padx=10)
        self.export = Button(controls,text="Save SVG",command=self.save,relief="flat",bg="#68e0bc",fg=BG,
                             padx=12,pady=4,font=(font,10,"bold"))
        self.export.pack(side="right")
        self.tip = Label(self.win,bg="#192535",fg=INK,text="",font=(font,10),pady=9)
        self.tip.pack(side="bottom",fill="x")
        self.canvas = Canvas(self.win,bg=BG,highlightthickness=0)
        self.canvas.pack(fill="both",expand=True)
        self.ops,self.tips = [],[]
        self.canvas.bind("<Configure>",self.draw)
        self.canvas.bind("<Motion>",self.hover)
        self.canvas.bind("<Leave>",self.clear)
        for control in (self.workload,self.span):
            control.bind("<<ComboboxSelected>>",self.update)

    def render(self,data):
        self.data = data
        options = ["All workloads"] + list(data["families"])
        self.workload.configure(values=options)
        if self.workload.get() not in options:
            self.workload.current(0)
        self.update()

    def update(self,event=None):
        family = self.workload.get() if self.workload.current()>0 else None
        hours = (None,24,168)[self.span.current()]
        self.ops,self.tips = chart(self.data,family=family,hours=hours)
        self.export.config(state="normal" if self.ops else "disabled")
        self.draw()

    def draw(self,event=None):
        c = self.canvas
        c.delete("all")
        self.clear()
        cw,ch = c.winfo_width(),c.winfo_height()
        if not self.ops:
            c.create_text(cw/2,ch/2,text="No timed arrivals in this view.",fill=MUTED,font=(self.font,13))
            return
        scale = self.scale = min(cw/W,ch/H)
        x0,y0 = self.x0,self.y0 = (cw-W*scale)/2,(ch-H*scale)/2
        for kind,x,y,*args in self.ops:
            x,y = x0+x*scale,y0+y*scale
            if kind=="text":
                s,size,col,bold,align = args
                c.create_text(x,y,text=s,fill=col,anchor={"start":"w","middle":"center","end":"e"}[align],
                              font=(self.font,-max(1,round(size*scale)),"bold" if bold else "normal"))
            elif kind=="line":
                u,v,col = args
                c.create_line(x,y,x0+u*scale,y0+v*scale,fill=col)
            else:
                w,h,col = args
                c.create_rectangle(x,y,x+w*scale,y+h*scale,fill=col,outline="")

    def clear(self,event=None):
        self.canvas.delete("guide")
        self.tip.configure(text="Hover over a bar for its time, repeat rate and workload counts.")

    def hover(self,event):
        if not self.tips:
            return
        x,y = (event.x-self.x0)/self.scale,(event.y-self.y0)/self.scale
        if not (LEFT<=x<RIGHT and TOP<=y<=BOTTOM):
            self.clear()
            return
        width = (RIGHT-LEFT)/len(self.tips)
        i = min(len(self.tips)-1,int((x-LEFT)/width))
        self.tip.configure(text=self.tips[i],wraplength=self.canvas.winfo_width()-24)
        self.canvas.delete("guide")
        start = self.x0+(LEFT+i*width)*self.scale
        self.canvas.create_rectangle(start,self.y0+TOP*self.scale,start+width*self.scale,
                                     self.y0+BOTTOM*self.scale,outline=MUTED,tags="guide")

    def save(self):
        dest = filedialog.asksaveasfilename(parent=self.win,initialfile="Duplicate-arrivals.svg",
                   defaultextension=".svg",filetypes=[("SVG chart","*.svg")])
        if dest:
            try:
                save_svg(dest,self.ops,self.tips)
            except OSError as err:
                messagebox.showerror("Could not save chart",str(err),parent=self.win)
