"""Rebuild the report's vector figures and native editable sources.
Run from docs/report-submission with Python 3.10+ and ReportLab.
"""
import csv, json, math, os, sys
import xml.etree.ElementTree as ET
from pathlib import Path
from reportlab.pdfgen.canvas import Canvas
from reportlab.lib.colors import HexColor as C
from reportlab.pdfbase import pdfmetrics as pm
from reportlab.pdfbase.ttfonts import TTFont

os.chdir(Path(__file__).resolve().parents[1])
W = 1000
ww, ink, muted = '#FFFFFF', '#132F49', '#415971'
blue, teal, red, gold, violet = '#1858A3','#006F69','#B63145','#974B0D','#6042A4'
sky, mint, pink, sand, ice, rule = '#EAF3FF','#E3F6F1','#FFEDF0','#FFF2DE','#F1F5F9','#C4D4E0'
reg, bold = 'Helvetica', 'Helvetica-Bold'
if Path('C:/Windows/Fonts/arialbd.ttf').exists():
    for key, f in [('AR','arial'), ('AB','arialbd')]:
        pm.registerFont(TTFont(key,'C:/Windows/Fonts/'+f+'.ttf'))
    reg, bold = 'AR','AB'
drawio = {'system','okx-gap','retry'}
plots = {'outcomes','latency','gvt-event'}
selected = set(sys.argv[1:])
built = set()

def start(name, height):
    global chart, H, c, elements, labels, lines, root, page, uid
    uid = 0
    chart,H = name,height
    elements,labels,lines = [],[],[]
    c=Canvas(None,pagesize=(W,H),invariant=True)
    c.setTitle('CryptoGuard | '+name)
    c.setAuthor('IT4043E | Group 2')
    page=ET.Element('mxfile',host='app.diagrams.net')
    diagram=ET.SubElement(page,'diagram',name=name,id=name)
    model=ET.SubElement(diagram,'mxGraphModel',pageWidth=str(W),pageHeight=str(H),grid='0',background=ww)
    root=ET.SubElement(model,'root')
    ET.SubElement(root,'mxCell',id='0')
    ET.SubElement(root,'mxCell',id='1',parent='0')

def primitive(kind,x,y,w,h,stroke,fill='transparent',lw=1.8,style='',**kw):
    global uid
    uid+=1
    ident=f'{chart}-{kind}-{uid}'
    e=dict(id=ident,type=kind,x=x,y=y,width=w,height=h,angle=0,strokeColor=stroke,
           backgroundColor=fill,fillStyle='solid',strokeWidth=lw,strokeStyle='solid',
           roughness=0,opacity=100,groupIds=[],frameId=None,roundness=None,seed=uid,
           version=1,versionNonce=uid,isDeleted=False,boundElements=[],updated=1,link=None,locked=False)
    e.update(kw)
    elements.append(e)
    if chart not in drawio:return
    attr={'id':ident,'parent':'1','value':kw.get('text','')}
    if kind in ('line','arrow'):
        pts=[(x+a,y+b) for a,b in kw['points']]
        head='block' if kind=='arrow' else 'none'
        style+=f'edgeStyle=none;rounded=0;endArrow={head};endFill=1;endSize=10;'
        cell=ET.SubElement(root,'mxCell',**attr,edge='1')
        g=ET.SubElement(cell,'mxGeometry',relative='1',attrib={'as':'geometry'})
        for key,(a,b) in zip(('sourcePoint','targetPoint'),[pts[0],pts[-1]]):
            ET.SubElement(g,'mxPoint',x=str(a),y=str(b),attrib={'as':key})
        if len(pts)>2:
            q=ET.SubElement(g,'Array',attrib={'as':'points'})
            for a,b in pts[1:-1]:ET.SubElement(q,'mxPoint',x=str(a),y=str(b))
    else:
        cell=ET.SubElement(root,'mxCell',**attr,vertex='1')
        ET.SubElement(cell,'mxGeometry',x=str(x),y=str(y),width=str(w),height=str(h),attrib={'as':'geometry'})
        if kind=='ellipse':style+='ellipse;'
        if kind=='text':stroke='none'
    cell.set('style',style+f'strokeColor={stroke};strokeWidth={lw};fillColor={fill if fill!="transparent" else "none"};')

def end():
    if selected and chart not in selected:return
    for j,(x,y,w,h,t) in enumerate(labels):
        if min(x,y,W-x-w,H-y-h)<-1:print(chart,'outside',t)
        for a,b,d,e,s in labels[:j]:
            if min(x+w,a+d)>max(x,a)+1 and min(y+h,b+e)>max(y,b)+1:print(chart,'overlap',t,s)
        for a,b,d,e in lines:
            if (a==d or b==e) and max(a,d)>x and min(a,d)<x+w and max(b,e)>y and min(b,e)<y+h:
                print(chart,'crossing',t,a,b,d,e)
    Path('figures/'+chart+'.pdf').write_bytes(c.getpdfdata())
    if chart in drawio:
        ET.indent(page)
        ET.ElementTree(page).write('diagrams/'+chart+'.drawio',encoding='utf-8',xml_declaration=True)
    elif chart not in plots:
        scene=dict(type='excalidraw',version=2,source='https://excalidraw.com',
                   elements=elements,appState=dict(viewBackgroundColor=ww,gridSize=None),files={})
        Path('diagrams/'+chart+'.excalidraw').write_text(json.dumps(scene,indent=1,ensure_ascii=False)+'\n',encoding='utf8')
    built.add(chart)

def rect(x,y,w,h,bg,rad=0,stroke=None,lw=1.6):
    c.setFillColor(C(bg));c.setStrokeColor(C(stroke or bg));c.setLineWidth(lw)
    c.roundRect(x,H-y-h,w,h,rad,fill=1,stroke=int(bool(stroke)))
    primitive('rectangle',x,y,w,h,stroke or bg,bg,lw if stroke else .4,
              'rounded=1;arcSize=10;' if rad else '',roundness={'type':3,'value':rad} if rad else None)

def dot(x,y,r,bg,stroke=None,lw=1.7):
    c.setFillColor(C(bg));c.setStrokeColor(C(stroke or bg));c.setLineWidth(lw)
    c.circle(x,H-y,r,fill=1,stroke=int(bool(stroke)))
    primitive('ellipse',x-r,y-r,2*r,2*r,stroke or bg,bg,lw if stroke else .4)

def path(pts,col,w=2,fill=False,dash=False,curve=False,arrowhead=False):
    if curve:
        pts=[tuple(sum(v*k for v,k in zip(axis,[(1-t)**3,3*t*(1-t)**2,3*t*t*(1-t),t**3])) for axis in zip(*pts)) for t in [i/12 for i in range(13)]]
    if fill:pts=pts+[pts[0]]
    x,y=pts[0]
    rel=[[u-x,v-y] for u,v in pts]
    width,height=[max(a)-min(a) for a in zip(*pts)]
    primitive('arrow' if arrowhead else 'line',x,y,width,height,col,col if fill else 'transparent',
              .4 if fill else w,'dashed=1;' if dash else '',points=rel,strokeStyle='dashed' if dash else 'solid',
              startBinding=None,endBinding=None,lastCommittedPoint=None,startArrowhead=None,endArrowhead='triangle' if arrowhead else None)
    c.saveState();c.setStrokeColor(C(col));c.setFillColor(C(col));c.setLineWidth(w);c.setLineJoin(1);c.setLineCap(1)
    if dash:c.setDash(7,6)
    p=c.beginPath();p.moveTo(x,H-y)
    for a,b in pts[1:]:p.lineTo(a,H-b)
    if fill:p.close()
    c.drawPath(p,stroke=int(not fill),fill=int(fill));c.restoreState()
    if arrowhead:
        lines.extend((*a,*b) for a,b in zip(pts,pts[1:]))
        a,b=pts[-2];u,v=pts[-1];theta=math.atan2(v-b,u-a)
        c.setFillColor(C(col));p=c.beginPath();p.moveTo(u,H-v)
        for t in [-.46,.46]:p.lineTo(u-12*math.cos(theta+t),H-v+12*math.sin(theta+t))
        p.close();c.drawPath(p,stroke=0,fill=1)

def arr(pts,col=blue,w=2.8,dash=False):path(pts,col,w,dash=dash,arrowhead=True)
def ar(x,y,a,b,col=blue,w=2.8,dash=False):arr([(x,y),(a,b)],col,w,dash)
def line(x,y,u,v,col=rule,w=1.7):path([(x,y),(u,v)],col,w)
def txt(x,y,t,s=21,col=ink,b=0,align=0,mx=1000):
    font=bold if b else reg
    s=min(s,mx/pm.stringWidth(t,font,1))
    w=pm.stringWidth(t,font,s)
    if s<16:print(chart,'small',t,round(s,1))
    x-=w*align
    labels.append((x,y-.48*s,w,.96*s,t))
    c.setFillColor(C(col));c.setFont(font,s);c.drawString(x,H-y-.34*s,t)
    primitive('text',x,y-.575*s,w,1.15*s,col,style=f'text;html=0;spacing=0;align=center;verticalAlign=middle;fontFamily=Arial;fontSize={s};fontColor={col};fontStyle={int(b)};',
              text=t,originalText=t,fontSize=s,fontFamily=2,textAlign='center',verticalAlign='middle',lineHeight=1.15,containerId=None,autoResize=True)
def ct(x,y,t,s=21,col=ink,b=0,mx=1000):txt(x,y,t,s,col,b,.5,mx)
def rt(x,y,t,s=21,col=ink,b=0,mx=1000):txt(x,y,t,s,col,b,1,mx)
def cell(x,y,w,h,title,sub='',col=blue,bg=sky,fs=23):
    rect(x,y,w,h,bg,11)
    rows=sub.split('|') if sub else []
    mid=y+h/2-14*len(rows)
    ct(x+w/2,mid,title,fs,col,1,w-15)
    for i,t in enumerate(rows):ct(x+w/2,mid+29+i*26,t,20,muted,0,w-14)
def cap(x,y,t,col=blue):txt(x,y,t,19,col,1)
def band(y,h,t,a,col=teal,bg=mint):
    rect(3,y,994,h,bg,9)
    txt(23,y+h/2,t,21,col,1)
    rt(977,y+h/2,a,20,ink)
def icon(n,x,y,a,col):
    k=a/40;pen=max(1.65,2.65*k)
    def p(u,v):return (x+u*k,y+v*k)
    def l(*pts):path([p(u,v) for u,v in pts],col,pen)
    def d(u,v,r=2.5):dot(*p(u,v),r*k,col)
    def o(u,v,r):dot(*p(u,v),r*k,ww,col,pen)
    def q(u,v,w,h,r=2):rect(*p(u,v),w*k,h*k,ww,r*k,col,pen)
    if n=='feed':
        for i,(u,v) in enumerate([(-13,3),(0,-5),(13,1)]):
            l((u,v-12),(u,v+12));q(u-3.5,v-6,7,12,1)
    if n=='stream':
        for v,u in [(-12,-6),(0,9),(12,-2)]:
            l((-17,v),(17,v));o(u,v,3.7)
    if n=='clock':
        o(0,1,16);l((0,-10),(0,1),(9,6));l((-4,-19),(4,-19))
    if n=='nodes':
        for u,v in [(0,-15),(-14,11),(14,11)]:l((0,0),(u,v));o(u,v,4)
        d(0,0,4.6)
    if n=='flow':
        l((-15,-11),(-5,-11),(5,0),(16,0));l((-15,11),(-5,11),(5,0));l((10,-6),(16,0),(10,6));d(-15,-11);d(-15,11)
    if n=='layers':
        l((-18,-9),(0,-17),(18,-9),(0,-1),(-18,-9));l((-18,0),(0,8),(18,0));l((-18,9),(0,17),(18,9))
    if n=='db':
        for v in [-12,0,12]:
            path([p(-15,v),p(-15,v+7),p(15,v+7),p(15,v)],col,pen,curve=True)
        path([p(-15,-12),p(-15,-19),p(15,-19),p(15,-12)],col,pen,curve=True)
        l((-15,-12),(-15,12));l((15,-12),(15,12))
    if n=='dash':
        q(-17,-14,34,28);l((-16,-7),(16,-7));l((-11,7),(-4,0),(2,4),(11,-3))
    if n=='history':
        path([p(-15,-3),p(-9,-27),p(21,-18),p(15,5)],col,pen,curve=True)
        path([p(15,5),p(12,19),p(-10,21),p(-15,7)],col,pen,curve=True)
        l((-17,-12),(-15,-3),(-6,-6));l((0,-8),(0,1),(7,5))
    if n=='ml':
        for u in [-13,13]:
            for v in [-10,10]:l((u,v),(0,0));d(u,v,4)
        o(0,0,5)
    if n=='chip':
        q(-12,-12,24,24,3)
        for i in [-7,0,7]:
            l((i,-17),(i,-12));l((i,12),(i,17));l((-17,i),(-12,i));l((12,i),(17,i))
        d(0,0,4)
    if n=='pulse':l((-18,0),(-10,0),(-4,-13),(3,14),(10,-4),(13,0),(18,0))
    if n=='file':
        l((-12,-16),(4,-16),(13,-7),(13,16),(-12,16),(-12,-16));l((4,-16),(4,-7),(13,-7));l((-6,1),(6,1));l((-6,8),(3,8))
    if n=='chain':
        l((0,-18),(15,-9),(15,9),(0,18),(-15,9),(-15,-9),(0,-18));l((-15,-9),(0,0),(15,-9));l((0,0),(0,18))
    if n=='search':
        o(-3,-3,12);l((6,6),(16,16))
    if n=='api':
        l((-10,-10),(-18,0),(-10,10));l((10,-10),(18,0),(10,10));l((4,-14),(-4,14))


# The same execution is plotted twice, once under each clock.
start('order',242)
for i,(title,marks) in enumerate([('Event time',[(0,'A'),(2,'C'),(3,'B')]),('Arrival time',[(1,'A'),(4,'B'),(5,'C')])]):
    y=67+103*i
    txt(10,y,title,23,ink,1)
    line(177,y,947,y,muted,2);ar(947,y,984,y,muted,2)
    for k,tag in marks:
        x=224+136*k
        color={'C':red,'A':teal,'B':blue}[tag]
        dot(x,y,20,color);ct(x,y,tag,22,ww,1)
        ct(x,y+41,'12:00:'+str(57+k) if k<3 else '12:01:0'+str(k-3),20,color,tag=='C')
path([(568,37),(568,230)],muted,2,dash=True)
ct(568,16,'12:01:00  /  minute boundary',19,muted,1)
end()

start('overview',574)
def hub(x,y,w,n,t,s,col,bg):
    rect(x,y,w,104,bg,12)
    icon(n,x+34,y+51,39,col)
    txt(x+68,y+32,t,23,col,1,mx=w-77)
    for i,z in enumerate(s.split('|')):txt(x+68,y+62+24*i,z,19,ink,mx=w-74)
def track(y,t,col):
    dot(14,y,7,ww,col,4);txt(33,y,t,19,col,1)
for y,t,cl in [(18,'01    LIVE EVENTS',blue),(200,'02    HISTORICAL CONTEXT',teal),(379,'03    INVESTIGATION',violet)]:track(y,t,cl)
hub(3,42,278,'feed','Collectors','Binance and OKX|Ethereum RPC',blue,sky)
hub(337,42,312,'stream','Kafka + PyFlink','Normalize trades|and transfer logs',blue,sky)
hub(705,42,292,'pulse','Flink detector','60 s trade windows|V1 or V2',blue,sky)
hub(3,224,278,'file','Historical files','Binance Vision|Wallet labels',teal,mint)
hub(337,224,312,'layers','Spark lakehouse','MinIO and Iceberg|Wallet graph',teal,mint)
hub(705,224,292,'db','Redis lookups','Hourly baselines|Wallet scores',teal,mint)
hub(705,403,292,'flow','Serving sink','Minute features|and emitted alerts',violet,'#F0EEFF')
hub(337,403,312,'db','MongoDB','Cases, features|Wallet risk and edges',violet,'#F0EEFF')
hub(3,403,278,'dash','FastAPI + UI','Case review|Wallet graph',violet,'#F0EEFF')
for y,cl in [(94,blue),(276,teal)]:
    ar(281,y,337,y,cl,4);ar(649,y,705,y,cl,4)
ar(705,455,649,455,violet,4);ar(337,455,281,455,violet,4)
ar(436,146,436,224,teal);txt(449,183,'Archive',19,teal,1)
ar(909,224,909,146,teal,2.5,True);rt(893,183,'Lookup',19,teal,1)
ar(436,328,436,403,teal);txt(449,365,'Wallet exports',19,teal,1)
line(677,268,677,284,ww,11)
arr([(787,146),(787,159),(677,159),(677,369),(845,369),(845,403)],blue,3.6)
txt(691,350,'Kafka outputs',19,blue,1)
band(523,48,'R1    Kubernetes on kind / WSL2','Replay uses separate topics and checkpoints.',ink,ice)
end()

start('capture',349)
for x,t in [(5,'01   RAW TOPIC'),(340,'02   CONSUMERS'),(691,'03   DESTINATIONS')]:cap(x,17,t)
rect(3,87,244,166,ice,11)
icon('stream',125,122,42,ink)
ct(125,167,'Kafka record',23,ink,1)
ct(125,199,'Original payload',20,muted)
ct(125,225,'Exchange identifiers',20,muted)
cell(333,68,265,100,'PyFlink','Map and validate')
cell(333,237,265,100,'Kafka archiver','Partition by hour',teal,mint)
cell(687,47,310,81,'Canonical trade','Common event schema')
cell(687,143,310,81,'Dead-letter queue','Rejected input and reason',red,pink)
cell(687,239,310,98,'MinIO Bronze','Compressed JSONL',teal,mint)
arr([(247,148),(283,148),(283,118),(333,118)])
arr([(247,191),(283,191),(283,287),(333,287)],teal)
arr([(598,100),(639,100),(639,87),(687,87)])
arr([(598,138),(639,138),(639,183),(687,183)],red,2.5,True)
ar(598,287,687,287,teal)
end()

start('detector',466)
cap(6,18,'SHARED INPUTS');cap(366,18,'ONE REDUCER AT STARTUP',red);cap(733,18,'OUTPUTS',teal)
cell(4,49,282,94,'Canonical trades','Validate and deduplicate')
cell(4,189,282,111,'60 s windows','Event time and watermark|Per venue and ALL')
cell(4,345,282,111,'Volume baseline','Hourly snapshot or EMA|Missing baseline: no z',ink,ice)
ar(145,143,145,189);ar(145,345,145,300,teal)
rect(356,49,308,407,pink,10)
rect(356,49,308,68,red,10)
icon('pulse',397,83,38,ww);txt(431,82,'Pump / dump',26,ww,1)
cell(371,135,278,103,'V1    Default','Fixed price, volume,|activity and buy gates',ink,ww)
ct(510,257,'OR',18,red,1)
cell(371,277,278,156,'V2    Optional','Adaptive threshold|Optional confirmation|and context signals',red,ww)
cell(730,49,267,95,'Minute features','Even without an alert',teal,mint)
cell(730,210,267,103,'Case state','Link a dump to|an open pump',teal,mint)
cell(730,360,267,96,'Alerts','Case ID, score, reasons',teal,mint)
ar(286,244,356,244)
arr([(286,209),(317,209),(317,33),(690,33),(690,96),(730,96)],teal,2.4)
ar(664,261,730,261,red);ar(864,313,864,360,teal)
end()

start('v2',313)
cap(4,17,'PRIMARY TEST',red);cap(360,17,'IF STILL UNDECIDED',blue);cap(729,17,'AFTER A DECISION',teal)
cell(4,47,271,131,'Pump rule','Weighted replaces|the default test|when enabled',red,pink)
cell(350,47,287,131,'Context checks','Peak or Sequence|may issue a pump|when enabled')
cell(720,47,277,131,'Refine evidence','Venue, model or|inflow signals can|refine the decision',teal,mint)
ar(275,111,350,111);ar(637,111,720,111,teal)
arr([(139,178),(139,221),(859,221),(859,178)],teal,2.5)
ct(500,202,'Primary pump or separate dump decision',19,teal,1)
band(253,55,'Diagnostics only','Wash indicators and five-minute context create no extra alerts.',ink,ice)
end()

def slab(x,y,a,b,d):
    for shift in (14,0):
        v=y+shift
        for pts,col in [([(-38,0),(0,14),(0,23),(-38,9)],b),([(0,14),(38,0),(38,9),(0,23)],d),([(-38,0),(0,-14),(38,0),(0,14)],a)]:
            path([(x+u,v+j) for u,j in pts],col,fill=True)
start('graph',556)
for x,title,s,colors in [(48,'Bronze','Logs and labels',('#F4B38A','#C47748','#91471F')),(377,'Silver','Typed transfers',('#C5DAE5','#7594A8','#425F76')),(723,'Gold','Wallet risk scores',('#FADD70','#DE9C24','#A96305'))]:
    slab(x,42,*colors);txt(x+55,32,title,23,ink,1);txt(x+55,64,s,20,muted)
ar(272,49,316,49,muted);ar(568,49,655,49,muted)
rect(3,108,994,287,ice,12)
cap(24,138,'DIRECTED EXPOSURE   /   ILLUSTRATIVE TRANSFERS',teal)
for x,y,s,col in [(70,211,'S',teal),(70,330,'U',muted),(458,263,'A',blue),(829,263,'B',blue)]:
    dot(x,y,30,col);ct(x,y,s,26,ww,1)
txt(117,197,'Seed',22,teal,1);txt(117,225,'40 USD',21)
txt(117,315,'Unexposed',22,muted,1);txt(117,343,'60 USD',21)
arr([(216,211),(325,211),(425,252)],teal,4)
arr([(248,330),(325,330),(425,275)],muted,3)
ar(490,263,794,263,blue,3.5)
ct(641,238,'Only source for B',20,muted)
for x,t,s in [(458,'0.20','0.5 × 40 / 100'),(829,'0.10','0.5 × 0.20')]:
    ct(x,198,t,32,blue,1);ct(x,324,s,21,ink,1)
ct(612,369,'If A is an exchange, exposure stops at A.',21,red,1)
cell(3,415,479,130,'Redis lookup','Score of 0.10 or more|Three-day expiry',teal,mint)
cell(517,415,480,130,'MongoDB investigation','Score of 0.01 or more|Separate export for wallet edges')
end()

start('labels',261)
# Use an aligned, inclusive minute scale.
def tx(m):return 454+17*m
for m in [-10,-2,0,10,15,30]:
    x=tx(m)
    ct(x,26,str(m) if m<=0 else '+'+str(m),19,ink,1)
    line(x,49,x,197)
txt(6,26,'Minutes from release',19,muted,1)
for y,t in [(85,'Training'),(166,'Evaluation')]:txt(6,y,t,23,ink,1)
rect(tx(-10),63,680,44,ice,5);rect(tx(-2),63,204,44,blue,5)
ct(346,85,'Excluded',19,muted);ct(522,85,'Positive',20,ww,1);ct(840,85,'Excluded',19,muted)
rect(tx(-10),144,680,44,mint,6);ct(523,166,'Eligible window start',20,teal,1)
path([(tx(15),48),(tx(15),204)],red,2.4,dash=True)
for y in [85,166]:dot(tx(15),y,7,ww,red,3)
ct(500,231,'At +15 min, a pump alert can match the event but the minute is excluded from training.',21,red,1)
end()


start('queries',355)
for x,n,t,col,bg in [(5,'dash','Browser',blue,sky),(304,'api','FastAPI',teal,mint),(735,'db','MongoDB',violet,'#F1EDFE')]:
    icon(n,x+24,30,37,col);txt(x+60,30,t,24,col,1)
for j,(title,url,record) in enumerate([('Alert feed','alerts','Alert documents'),('Case history','cases/{case_id}','Case, alerts, features'),('Wallet lookup','wallets/{address}/risk','Risk score'),('Transfer graph','wallets/{address}/graph','Directed edges')]):
    y=101+69*j
    for x,w,t,col,bg in [(3,229,title,blue,sky),(290,387,'GET /'+url,teal,mint),(727,270,record,violet,'#F1EDFE')]:
        rect(x,y-26,w,52,bg,8);ct(x+w/2,y,t,21,col,x==3)
    ar(232,y,290,y,muted);ar(677,y,727,y,muted)
end()

start('layouts',337)
rect(3,6,994,322,ww,13,muted,2)
rect(16,16,968,51,ink,8)
ct(500,42,'ONE PHYSICAL HOST     /     WSL2   +   Docker   +   kind',21,ww,1)
line(362,86,362,309)
cap(36,102,'SINGLE NODE')
cap(390,102,'THREE WORKERS',teal)
rect(34,136,297,163,sky,9)
icon('chain',183,165,41,blue)
ct(183,206,'One kind node',22,blue,1)
ct(183,240,'Control plane + workloads',20,ink)
ct(183,272,'One Kafka broker',20,muted)
cell(391,135,565,56,'Control plane','',teal,mint)
for i in range(3):
    x=391+193*i
    ar(x+90,191,x+90,225,teal)
    rect(x,225,179,59,mint,9)
    icon('chain',x+34,254,33,teal)
    txt(x+63,254,'Worker '+str(i+1),21,teal,1)
ct(677,313,'Three Kafka brokers across the cluster',18,muted)
end()

start('replay',405)
for y,t,col,bg,items in [
    (4,'01   REPLAY WITH A FRESH RUN ID',blue,sky,[('Binance Vision','Trades by UTC date'),('Kafka replay','Dedicated topics'),('Bounded Flink','Final watermark')]),
    (141,'02   RECONCILE ONE RUN',gold,sand,[('Replay sink','Wait for writes'),('Compare counts','Input and feature rows'),('Check conversion','BTC manifest if used')]),
    (278,'03   MATCH ELIGIBLE PUMPS',teal,mint,[('Select alerts','Binance only, omit ALL'),('Match labels','Start at -10 to +30 min'),('Score coverage','Recall and precision')])]:
    cap(7,y+17,t,col)
    rect(4,y+39,992,83,bg,9)
    for j,(a,b) in enumerate(items):
        x=4+345*j
        glyph=[['history','stream','clock'],['db','layers','search'],['pulse','file','dash']][y//137][j]
        icon(glyph,x+29,y+80,36,col)
        txt(x+61,y+64,a,22,col,1,mx=236)
        txt(x+61,y+95,b,19,ink,mx=235)
        if j<2:ar(x+294,y+79,x+338,y+79,col)
rt(992,21,'Strict USD by default',19,muted)
rt(992,158,'00:00 UTC uses the prior day’s 23:59 close',19,gold)
rt(992,295,'Only after the checks pass',19,teal)
end()

start('retry',343)
band(5,60,'Fault after a durable write','The dump is stored before the next checkpoint.',ink,ice)
for i,(tag,sub,last,cl,bg) in enumerate([('New alert ID','5 distinct IDs','Extra alert',red,pink),('Reuse cached ID','4 distinct IDs','Cases agree',teal,mint)]):
    y=89+130*i
    for j,(title,note) in enumerate([('Restore','Open pump'),('Retry',tag),('5 writes',sub),(last,'Case counts: '+('3 and 2' if not i else '2 and 2'))]):
        x=4+259*j
        cell(x,y,215,101,title,note,cl if j else ink,bg if j else ice,22)
        if j<3:ar(x+215,y+51,x+259,y+51,cl)
end()

start('okx-gap',290)
txt(12,26,'1108372444',24,ink,1);rt(983,26,'1108372458',24,ink,1)
line(180,27,360,27,blue,3);ar(640,27,816,27,blue,3);ct(500,26,'ID increment of 14',22,blue,1)
for j,(s,cl,bg,status) in enumerate([('Assume one fill',red,pink,'13 unexplained fills'),('Use the fill count',teal,mint,'0 unexplained fills')]):
    y=112+j*106
    txt(10,y,s,22,ink,1)
    for i in range(14):
        x=258+i*32
        active=j or i==13
        rect(x,y-20,23,40,cl if active else ww,3,cl,1.6)
        if not active:ct(x+11,y,'?',17,red,1)
    rect(728,y-29,265,58,bg,8);ct(860,y,status,22,cl,1)
ct(484,274,'Each block represents one execution in the ID interval.',19,muted)
end()

start('watermark',269)
cap(7,19,'POLICY');cap(327,19,'SAME ARRIVAL ORDER');cap(826,19,'RETAINED')
for j,(t,sub,total) in enumerate([('Shared clock','Newest timestamp','2 / 4'),('Per-venue clocks','Active venues only','4 / 4')]):
    y=96+j*111
    if j:line(6,y-56,988,y-56)
    txt(7,y-12,t,22,ink,1);txt(7,y+17,sub,19,muted)
    for i in range(4):
        x=273+128*i
        reject=not j and i>=2
        rect(x,y-40,114,80,pink if reject else mint,8)
        ct(x+57,y-13,'OKX' if i<2 else 'Binance',20,ink,1)
        ct(x+57,y+15,'Late' if reject else 'Kept',19,red if reject else teal,1)
    ct(890,y,total,32,teal if j else red,1)
end()

lanes=[
('01    ACQUISITION     /     R2','#1E55A7','#EFF6FF',
 [('Market and chain','Trade sockets','Ethereum logs'),('Kafka raw','Native symbols','Token addresses'),('PyFlink adapters','Side, time, gaps','Rejects to DLQ'),('Kafka canonical','Trades by symbol','Transfer updates')]),
('02    MARKET DECISIONS     /     R3','#6334B0','#F5F2FF',
 [('Canonical trades','Validate event IDs','Remove repeats'),('Minute features','Venue and ALL','Redis or EMA'),('One reducer','V1 default','V2 by selection'),('Kafka outputs','Minute features','Alerts by case ID')]),
('03    INVESTIGATION     /     R5','#A32257','#FFF2F5',
 [('Serving sink','Consume alerts','Read features'),('MongoDB','Cases and alerts','Market history'),('FastAPI','REST queries','Alert WebSocket'),('Dashboard','Case and market','Wallet graph')]),
('04    HISTORY     /     R2 + R4','#116E54','#ECF9F5',
 [('Archive and files','Kafka archive','Vision and labels'),('MinIO Bronze','Native objects','Hourly JSONL'),('Spark + Iceberg','Silver to Gold','Batch and stream'),('Hourly baselines','Gold snapshots','Redis lookup')]),
('05    WALLET EXPOSURE     /     R4 + R5','#106947','#F2F9EE',
 [('Silver transfers','Confirmed value','Dated labels'),('Spark graph','Directed joins','Three hops'),('Wallet scores','Gold risk table','Exchange cap'),('Lookup exports','Redis for R3','MongoDB for R5')]),
('06    MODEL REVIEW     /     R5','#086D80','#ECF9FB',
 [('Gold minutes','Event labels','Control days'),('Time split','Seven features','Holdout gap'),('Candidate models','MLlib and peers','MLflow tracking'),('Promotion gate','Check coverage','Challenger held')]),
('07    HISTORICAL REPLAY     /     R2 + R3 + R5','#A4520D','#FFF6E9',
 [('Binance Vision','Trades and dates','Prior BTC close*'),('Replay producer','Fresh run ID','Minute manifest*'),('Bounded Flink','Terminal watermark','Replay topics'),('Sink and scoring','Run-specific reads','Match pump alerts')]),
('08    OPERATIONS     /     R1','#345675','#F1F5FA',
 [('Kubernetes','kind on WSL2','or one VPS'),('Workloads','Kafka and Flink','Spark and Airflow'),('Prometheus','Service counters','Runtime metrics'),('Grafana','Lag and delay','Cluster health')])]

start('system',1086)
for i,(title,cl,bg,items) in enumerate(lanes):
    y=4+i*127
    rect(3,y,994,118,bg,9)
    txt(17,y+20,title,18,cl,1)
    for j,(title,s,a) in enumerate(items):
        x=126+j*249
        if j<3:
            ar(x+104,y+70,x+143,y+70,cl,2.3)
            dot(x+104,y+70,4,ww,cl,2)
        ct(x,y+51,title,21,ink,1,208)
        ct(x,y+77,s,18,muted,0,210);ct(x,y+99,a,18,muted,0,210)
ct(500,1036,'* BTC conversion uses the prior closed minute. Strict USD is the default.',19,ink,1)
ct(500,1068,'Check the replay manifest and the resolved Redis database before comparing runs.',19,muted)
end()

def records(key):
    with open('evidence/'+key+'.csv',encoding='utf8') as f:return list(csv.DictReader(f))

start('gvt-event',487)
cap(9,19,'GVT / BTC     17 SEP 2020    ·    UTC',ink)
rt(989,19,'Price in satoshis per token',20,muted)
rows=records('gvt-2020-09-17')
def price(a):return 284-(float(a)-13000)*.041
rect(399,57,76,369,sand,4)
for k in [13000,15000,17000,18000]:
    y=price(k);line(84,y,981,y);rt(76,y,f'{k:,}',18,muted)
for k in [0,8,16]:
    y=426-k*5.2;line(84,y,981,y);rt(76,y,str(k),18,muted)
for i,r in enumerate(rows):
    x=95+i*36
    if i%4==0:ct(x,455,r['minute_utc'],19,muted)
    if not int(r['trades']):continue
    op,hi,lo,close=[price(r[key+'_sat']) for key in ['open','high','low','close']]
    col=teal if close<=op else red
    line(x,hi,x,lo,col,2.3)
    rect(x-10,min(op,close),20,max(2,abs(close-op)),ww if close<=op else col,0,col,2.4)
    h=float(r['quote_btc'])*5.2
    rect(x-10,426-h,20,h,blue)
txt(85,312,'Turnover (BTC)',19,muted,1)
rect(98,99,235,69,ww,3);rect(584,98,378,65,ww,3)
txt(109,121,'17:59   /   526 trades',22,teal,1)
txt(109,155,'Close at 17,120',20,ink);ar(328,121,403,price(17120),teal,2)
txt(598,122,'18:00   /   1,776 trades',22,red,1)
txt(598,152,'High of 18,000 · Close at 14,320',20,ink)
ar(583,127,470,89,red,2)
end()

start('outcomes',317)
rows=records('weighted-events')
for x,t in [(11,'PAIR'),(237,'EVENTS BY DATE'),(589,'EVENTS HIT'),(777,'ALERTS MATCHED')]:cap(x,20,t,muted)
for j,sym in enumerate(['ICN-BTC','BNT-BTC','EDO-BTC']):
    group=[r for r in rows if r['pair']==sym]
    y=83+j*70
    if j!=1:rect(4,y-32,991,64,ice,6)
    txt(16,y,sym,23,ink,1)
    hits=[int(r['matched_pumps'])>0 for r in group]
    for i,hit in enumerate(hits):
        x=253+71*i
        dot(x,y,19,teal if hit else ww,teal if hit else muted,2)
        ct(x,y,'+' if hit else '-',23,ww if hit else muted,1)
    m,a=[sum(int(r[k]) for r in group) for k in ['matched_pumps','pumps']]
    ct(650,y,f'{sum(hits)} / {len(hits)}',24,ink,1)
    ct(861,y,f'{m} / {a}' if a else 'No alerts',23,ink,1)
ct(500,290,'+   Detected          -   Missed                 Events run from newest to oldest within each pair.',20,muted)
end()

start('latency',374)
rows=records('simulated-latency')
def sec(x):return 266+(x-8.6)*298
cap(5,22,'BASELINE READ',ink);cap(293,22,'WINDOW TO ALERT   /   SECONDS',ink);rt(990,22,'p95',20,ink,1)
for k in (9,9.5,10,10.5):
    x=sec(k)
    path([(x,62),(x,312)],red if k==10 else rule,2,dash=k==10)
    ct(x,341,str(k),19,red if k==10 else muted,1)
for j in range(4):
    trial=j//2+1;delay=j%2*100
    data=sorted(float(r['window_to_alert_ms'])/1000 for r in rows if int(r['trial'])==trial and int(r['delay_per_get_ms'])==delay)
    y=86+65*j;cl=gold if delay else blue
    txt(9,y,'Trial '+str(trial),21,ink,1);txt(103,y,'+100 ms' if delay else 'Normal',20,cl,1)
    line(257,y,864,y,rule,1)
    for i,a in enumerate(data):dot(sec(a),y+6.6*(i-3.5),3.2,cl)
    rt(986,y,f'{data[math.ceil(.95*len(data))-1]:.3f} s',21,cl,1)
end()

# The live trigger runs on the watermark clock, not wall time.
start('window-clock',329)
cap(8,19,'EVENT TIME',blue)
rt(990,19,'Trades belong to the minute in which they occurred.',20,muted)
rect(9,48,636,52,sky,7)
rect(648,48,343,52,ice,7)
ct(326,74,'12:00:00  to  12:01:00    /    60 seconds',22,blue,1)
ct(819,74,'Next minute',21,muted,1)
cap(8,141,'WATERMARK PROGRESS',teal)
rt(990,141,'Out-of-order allowance: 5 s',20,muted)
for x,u,col in [(14,385,blue),(385,723,teal),(723,978,red)]:
    line(x,219,u,219,col,4)
ar(974,219,990,219,red,4)
for x,t,col in [(385,'First emission',blue),(723,'State cleared',red)]:
    dot(x,219,8,ww,col,4)
    ct(x,187,t,21,col,1)
for x,t,s,col in [(183,'Accumulate','Build the minute',blue),(554,'30 s allowed lateness','Late trade revises features',teal),(856,'Expired trade','Send to DLQ',red)]:
    ct(x,257,t,22,col,1);ct(x,290,s,20,ink)
end()

# The last alert extends the merge horizon, including a dump at its boundary.
start('case-lifecycle',353)
cap(8,17,'V1   /   ONE SYMBOL AND VENUE')
rt(990,17,'Only scored minutes can trigger a decision.',19,muted)
cell(9,113,274,120,'No active case','A drop alone|cannot open a case',ink,ice)
cell(530,113,301,120,'Active pump case','Keep the case ID|on a qualifying alert',teal,mint)
ar(283,173,530,173,blue,3.2)
ct(406,143,'Pump qualifies',21,blue,1)
ct(406,202,'New case ID',19,muted)
arr([(831,173),(953,173),(953,74),(683,74),(683,113)],teal,3)
ct(615,53,'Another pump or a dump renews the same case',20,teal,1)
arr([(677,233),(677,274),(147,274),(147,233)],red,2.8,True)
ct(425,255,'Gap exceeds 30 min',20,red,1)
band(300,49,'At exactly 30 min','A return of -10% or lower still qualifies as a dump.',ink,ice)
end()

start('fx-clock',323)
cap(7,18,'UTC   /   ONE TRADE ACROSS TWO PRICING POLICIES')
rt(990,18,'Example quantity: 0.02 BTC',20,muted)
rect(9,54,429,93,mint,10)
rect(456,54,535,93,sand,10)
ct(222,84,'23:59 candle',24,teal,1)
ct(222,119,'Close: 60,000 USDT per BTC',20,ink)
ct(724,84,'00:00 candle',24,gold,1)
ct(724,119,'Close: 61,000 USDT per BTC',20,ink)
ar(15,172,987,172,ink,2.5)
for x,t,col in [(447,'00:00',teal),(552,'00:00:10',blue),(975,'00:01',gold)]:
    dot(x,172,7,ww,col,3)
    ct(x-14 if x>970 else x,201,t,20,col,1)
txt(567,153,'Trade',19,blue,1)
cell(9,232,429,83,'Replay    /    1,200 USD','Last close available at the trade',teal,mint)
cell(456,232,535,83,'Batch fill    /    1,220 USD','Current close available only after the minute',gold,sand)
end()


# Positions within a run are illustrative. No ordering of alert IDs is implied.
start('event-matches',371)
events=records('weighted-events')
assert len(events)==10
pairs=[r['pair'].split('-')[0] for r in events]
matched=sum(int(r['matched_pumps']) for r in events)
eligible=sum(int(r['pumps']) for r in events)
reached=sum(int(r['matched_pumps'])>0 for r in events)
cap(8,22,'WEIGHTED   /   HELD-OUT RUNS')
rt(990,22,'One column per announcement, grouped by pair',19,muted)
cols=[185,254,323,406,475,544,630,701,797,920]
for a,b,t in [(0,2,'ICN'),(3,5,'BNT'),(6,9,'EDO')]:
    assert all(k==t for k in pairs[a:b+1])
    rect(cols[a]-34,55,cols[b]-cols[a]+68,39,ice,5)
    ct((cols[a]+cols[b])/2,75,t,21,ink,1)
txt(8,133,'Events',22,ink,1);txt(8,220,'Alerts',22,ink,1)
for x,r in zip(cols,events):
    count,yes=int(r['pumps']),int(r['matched_pumps'])
    for j in range(count):
        u=x+(j-(count-1)/2)*33
        if j<yes:line(x,133,u,220,teal,2.5)
        if j<yes:dot(u,220,12,teal)
        else:
            dot(u,220,13,ww,red,2.3)
            line(u-5,215,u+5,225,red,2.2);line(u-5,225,u+5,215,red,2.2)
    dot(x,133,14,blue if yes else ww,blue if yes else muted,2.4)
    if not yes:line(x-6,133,x+6,133,muted,2.6)
txt(157,176,'No eligible alert in these five runs',19,muted)
ct(500,263,'Lines mark matches. The crossed circle is an unmatched pump alert.',19,muted)
cell(7,290,481,75,f'Recall    {reached} / {len(events)}   =   {reached/len(events):.0%}','Events with at least one match',blue,sky)
cell(510,290,483,75,f'Precision    {matched} / {eligible}   =   {matched/eligible:.1%}','Alerts with a matching event',teal,mint)
end()

# Aggregate counts from the recorded replay. The block lengths do not encode time.
start('partition-skew',410)
runs={r['condition']:r for r in records('partition-replay')}
assert all(int(r['input_trades'])==7157+5963 for r in runs.values())
cap(8,19,'BOUNDED REPLAY   /   13,120 TRADES')
rt(990,19,'Processing order, schematic',19,muted)
for j,(key,title,col,bg) in enumerate([('before','Early watermark',red,pink),('after','Terminal watermark',teal,mint)]):
    x=7+j*506
    rect(x,53,480,348,bg,12)
    txt(x+19,84,title,24,col,1)
    for k,(label,n) in enumerate([('SNGLS','5,963'),('SNM','7,157'),('Empty','0')]):
        y=149+k*55
        txt(x+19,y,label,19,ink,1)
        line(x+117,y,x+452,y,muted,1.3)
        if k==2:
            dot(x+123,y,6,ww,muted,2)
            txt(x+135,y-14,'No records',17,muted)
        else:
            u=x+(119 if k==0 else 285)
            block=red if k==1 and not j else blue
            rect(u,y-17,120,34,block,6)
            ct(u+60,y,n,20,ww,1)
    mark=x+(259 if j==0 else 433)
    path([(mark,118),(mark,285)],col,2.7,dash=True)
    dot(mark,116,5,col)
    rt(mark-10,113,'Windows close',17,col,1)
    r=runs[key]
    ct(x+240,310,f"{int(r['late_rejects']):,} late rejects",25,col,1)
    ct(x+240,356,f"{int(r['features']):,} feature rows    /    {r['all_alerts']} alerts",21,ink,1)
end()

if selected-built:raise ValueError(selected-built)
print('Rendered',len(built),'figures.')
