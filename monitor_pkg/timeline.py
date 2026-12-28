"""Local-time arrival chart. Shared drawing commands for Tk and standalone SVG."""
from collections import Counter
from datetime import datetime
from html import escape
from math import ceil, log10, floor
from pathlib import Path

W, H = 1200, 712
LEFT, RIGHT, TOP, BASE, LOW, BOTTOM = 76, 1164, 193, 423, 502, 602
BG, INK, MUTED, GRID = "#101a29", "#f3f7fb", "#b0c1d6", "#304156"
COLOURS = {"v1.96 Core 110k": "#47d5be", "v1.96 Erkal": "#ffb65e",
           "v1.97 Orbit Fitting": "#ac9aff", "v1.96 Core 40k": "#75baff", "Other": "#f888a4"}

def local(ts, fmt="%d %b %H:%M"):
    return datetime.fromtimestamp(ts).strftime(fmt)

def bins(data, family=None, hours=None, until=None):
    sessions = data["sessions"]
    arrivals = [(ts,f,r) for ts,f,r in data["arrivals"] if ts and ts>0 and (not family or f==family)
                and (until is None or ts<until)]
    if not arrivals:
        return
    first = min(a[0] for a in arrivals)
    end = until or max([s[1] for s in sessions] + [a[0] for a in arrivals])
    if hours:
        first = max(first,end-hours*3600)
    step = next((h for h in (1,2,3,6,12,24,48,72,168,336,720)
                 if end-first <= 120*h*3600), 8760)*3600
    start = datetime.fromtimestamp(first).replace(minute=0,second=0,microsecond=0)
    if step>3600:
        start=start.replace(hour=start.hour//(step//3600)*(step//3600))
    start=start.timestamp()
    n=max(1,ceil((end-start)/step))
    counts=[Counter() for _ in range(n)]
    received=[0]*n
    labels=Counter()
    for ts,f,repeat in arrivals:
        if ts<start or (hours and ts<first):
            continue
        i=min(n-1,int((ts-start)//step))
        received[i]+=1
        counts[i][f]+=int(repeat)
        labels[f]+=int(repeat)
    gaps=[]
    if sessions:
        cursor=start
        for a,b,*_ in sorted(sessions):
            if a>cursor and cursor<end:
                gaps.append((cursor,min(a,end)))
            cursor=max(cursor,b)
        if cursor<end:
            gaps.append((cursor,end))
    return start,end,step,counts,received,labels,gaps

def ceiling(n):
    unit=10**floor(log10(max(1,n)))
    return next(int(k*unit) for k in (1,1.2,1.5,2,3,4,5,6,8,10) if int(k*unit)>=max(1,n))

def chart(data, family=None, hours=None, until=None, zone="local time"):
    series=bins(data,family,hours,until)
    if not series:
        return [],[]
    start,end,step,counts,received,labels,gaps=series
    totals=[sum(c.values()) for c in counts]
    num=sum(totals)
    units=sum(received)
    n=len(counts)
    dx=(RIGHT-LEFT)/n
    def xpos(t):
        return LEFT+dx*(t-start)/step
    ops=[]
    def rect(x,y,w,h,c):
        ops.append(("rect",x,y,w,h,c))
    def txt(x,y,s,size=15,c=MUTED,b=False,align="start"):
        ops.append(("text",x,y,str(s),size,c,b,align))
    def line(x,y,x2,y2,c=GRID):
        ops.append(("line",x,y,x2,y2,c))
    rect(0,0,W,H,BG)
    txt(43,31,"MILKYWAY@HOME    /    WORKUNIT MONITOR",14,"#85dfd4",True)
    txt(RIGHT,31,f"{local(start)}  –  {local(end, '%d %b %Y %H:%M')}   ·   {zone}",15,MUTED,False,"end")
    txt(42,75,"When duplicate workunits arrived",33,INK,True)
    txt(43,113,f"{num:,} extra copies among {units:,} classified WUs" +
        (f"   ·   {num/units:.2%} repeats" if units else ""),19,INK)
    x=45
    for name,colour in COLOURS.items():
        if name in labels:
            rect(x,146,13,13,colour)
            txt(x+21,152,f"{name}   {labels[name]:,}",15,INK,True)
            x+=max(158,len(name)*8+92)
    period="hour" if step==3600 else f"{step//3600} h"
    txt(RIGHT,152,"Extra copies per "+period,15,MUTED,False,"end")
    txt(44,471,"All classified arrivals per "+period,18,INK,True)
    txt(RIGHT,471,"Includes first copies and repeats",14,MUTED,False,"end")
    ymax=ceiling(max(totals))
    vmax=ceiling(max(received))
    for a,b in gaps:
        for y1,y2 in ((TOP,BASE),(LOW,BOTTOM)):
            rect(xpos(a),y1,xpos(b)-xpos(a),y2-y1,"#283345")
    for upper,lower,limit in [(TOP,BASE,ymax),(LOW,BOTTOM,vmax)]:
        ticks=(5 if limit%5==0 else 4 if limit%4==0 else 3 if limit%3==0 else 2 if limit%2==0 else 1)
        if upper==LOW and ticks>3:
            ticks=3 if limit%3==0 else 2 if limit%2==0 else 1
        for j in range(ticks+1):
            y=lower-(lower-upper)*j/ticks
            line(LEFT,y,RIGHT,y)
            txt(LEFT-13,y,str(int(limit*j/ticks)),14,MUTED,False,"end")
    pad=max(1,min(5,dx*0.13))
    tips=[]
    for i,(c,v) in enumerate(zip(counts,received)):
        t=start+i*step
        x=LEFT+i*dx
        if i and local(t,"%d")!=local(t-step,"%d") and step<=24*3600:
            for y1,y2 in ((TOP,BASE),(LOW,BOTTOM)):
                line(x,y1,x,y2,"#485c75")
        w=min(60,dx-2*pad)
        y=BASE
        for name,colour in COLOURS.items():
            height=c[name]*(BASE-TOP)/ymax
            if height:
                y-=height
                rect(x+(dx-w)/2,y,w,height,colour)
        if v:
            height=v*(BOTTOM-LOW)/vmax
            rect(x+(dx-w)/2,BOTTOM-height,w,height,"#769cc6")
        desc=f"{local(t)} – {local(min(end,t+step),'%H:%M' if step<86400 else '%d %b %H:%M')}   |   {totals[i]} repeats / {v} WUs"
        if v:
            desc+=f" ({totals[i]/v:.1%})"
        desc+="".join("    "+f"{k}: {val}" for k,val in c.items() if val)
        if any(a<t+step and b>t for a,b in gaps):
            desc+="    Partial coverage"
        tips.append(desc)
    for a,b in gaps:
        if xpos(b)-xpos(a)>135:
            mid=(xpos(a)+xpos(b))/2
            txt(mid,TOP+54,"Monitor off",15,INK,True,"middle")
            txt(mid,TOP+77,f"{(b-a)/3600:.1f} hours",14,MUTED,False,"middle")
    if max(totals):
        idx=totals.index(max(totals))
        txt(LEFT+(idx+.5)*dx,BASE-max(totals)*(BASE-TOP)/ymax-13,max(totals),15,INK,True,"middle")
    spacing=next((k for k in (1,2,3,4,6,8,12,24,48,96) if dx*k>=66),n)
    prev=-100
    for i in range(n):
        x=LEFT+dx*i
        t=start+i*step
        hour=int(local(t,"%H"))
        if step*spacing<86400:
            tick=(not i or hour%max(1,spacing*(step//3600))==0)
        else:
            tick=i%spacing==0
        if not tick or x-prev<58:
            continue
        date_label=i==0 or hour==0 or step*spacing>=86400
        txt(x,624,local(t,"%d %b" if date_label else "%H:%M"),14,INK if date_label else MUTED,date_label,"middle")
        if i==0 and hour!=0 and step<86400:
            txt(x,642,local(t,"%H:%M"),12,MUTED,False,"middle")
        prev=x
    txt(44,670,"Each additional WU with the same effective inputs counts once, at its BOINC receipt time.",15,INK)
    txt(44,694,"Shading marks incomplete coverage. Queued WUs can still supply timestamps from those periods.",14,MUTED)
    return ops,tips

def save_svg(path,ops,tips):
    out=[f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}">',
         '<title>MilkyWay duplicate arrivals</title>',
         '<style>text{font-family:Segoe UI,Arial,sans-serif}.hit:hover{fill-opacity:0.10}</style>']
    for kind,*v in ops:
        if kind=="text":
            x,y,s,size,c,b,anchor=v
            out.append(f'<text x="{x}" y="{y+size*.34}" text-anchor="{anchor}" font-weight="{700 if b else 400}" fill="{c}" font-size="{size}">{escape(s)}</text>')
        elif kind=="line":
            x,y,u,z,c=v
            out.append(f'<line x1="{x}" y1="{y}" x2="{u}" y2="{z}" stroke="{c}"/>')
        else:
            x,y,w,h,c=v
            out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" fill="{c}"/>')
    for i,tip in enumerate(tips):
        w=(RIGHT-LEFT)/len(tips)
        out.append(f'<rect class="hit" x="{LEFT+i*w}" y="{TOP}" width="{w}" height="{BOTTOM-TOP}" fill="white" fill-opacity="0"><title>{escape(tip)}</title></rect>')
    Path(path).write_text("\n".join(out+["</svg>"]),encoding="utf-8")
