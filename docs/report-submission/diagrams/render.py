"""Render the Draw.io lane diagrams and the outcome chart from the report files."""
from pathlib import Path
import csv, xml.etree.ElementTree as ET
from reportlab.pdfgen.canvas import Canvas
from reportlab.lib.colors import HexColor
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from html import escape
fonts = Path("C:/Windows/Fonts")
if (fonts/"arial.ttf").exists():
    for name, fn in [('AR','arial.ttf'),('AB','arialbd.ttf')]:
        pdfmetrics.registerFont(TTFont(name, str(fonts/fn)))
    regular, bold = 'AR','AB'
else:
    regular,bold = 'Helvetica','Helvetica-Bold'
ink='#142E49'
muted='#334D67'
white='#FFFFFF'
def start(name,w,h):
    global c,W,H,file,root,layer,rects,chart
    W,H=w,h
    chart=name
    c=Canvas('figures/'+name+'.pdf',pagesize=(W,H))
    c.setTitle('CryptoGuard | '+name)
    c.setAuthor('IT4043E | Group 2')
    file=ET.Element('mxfile',host='app.diagrams.net')
    page=ET.SubElement(file,'diagram',id='cg-'+name,name='CryptoGuard')
    model=ET.SubElement(page,'mxGraphModel',page='1',grid='1',gridSize='10',pageWidth=str(w),pageHeight=str(h),background=white)
    root=ET.SubElement(model,'root')
    ET.SubElement(root,'mxCell',id='0')
    ET.SubElement(root,'mxCell',id='1',parent='0')
    layer='1'
    rects={}
def label(x,y,s,size=22,col=ink,b=False,left=False,width=None):
    face=bold if b else regular
    if width:
        size=min(size,(width-8)/max(1,pdfmetrics.stringWidth(s,face,1)))
    c.setFillColor(HexColor(col))
    c.setFont(face,size)
    (c.drawString if left else c.drawCentredString)(x,H-y-size*.34,s)
    return round(size,2)
def box(i,x,y,w,h,col,bg,lines,radius=12,off=0,gap=28):
    rects[i]=(x,y,w,h)
    if bg!='none':
        c.setFillColor(HexColor(bg))
        if col!='none':
            c.setLineWidth(1.8)
            c.setStrokeColor(HexColor(col))
        c.roundRect(x,H-y-h,w,h,radius,stroke=int(col!='none'),fill=1)
    html=[]
    for n,(s,sz,cl,b) in enumerate(lines):
        size=label(x+off if off else x+w/2,y+h/2+(n-(len(lines)-1)/2)*gap,s,sz,cl,b,bool(off),w-2*off-8)
        line=('<b>'+escape(s)+'</b>') if b else escape(s)
        html.append('<span style="font-size:'+str(size)+'px;color:'+cl+'">'+line+'</span>')
    style=('rounded=1;arcSize=15;html=1;whiteSpace=wrap;verticalAlign=middle;spacing=0;strokeWidth=1.8;fontFamily=Arial;'
           +'strokeColor='+col+';fillColor='+bg+';'+('align=left;spacingLeft='+str(off)+';' if off else 'align=center;'))
    parent=i.split('-')[0] if i.startswith('lane') and '-' in i else '1'
    if parent!='1':
        x-=rects[parent][0];y-=rects[parent][1]
    elif i.startswith('lane'):
        style+='container=1;collapsible=0;recursiveResize=0;'
    cell=ET.SubElement(root,'mxCell',id=i,vertex='1',parent=parent,style=style,value='<br>'.join(html))
    ET.SubElement(cell,'mxGeometry',x=str(x),y=str(y),width=str(w),height=str(h),**{'as':'geometry'})
def edge(a,b,color):
    x,y,w,h=rects[a]
    tx,ty,tw,th=rects[b]
    assert y+h/2==ty+th/2 and x+w<tx
    y=H-y-h/2
    c.setStrokeColor(HexColor(color));c.setLineWidth(2.7)
    c.line(x+w+1,y,tx-4,y)
    c.line(tx-14,y+7,tx-2,y);c.line(tx-14,y-7,tx-2,y)
    cell=ET.SubElement(root,'mxCell',id=a+'-to-'+b,edge='1',source=a,target=b,parent=a.split('-')[0] if a.startswith('lane') else '1',style='html=1;rounded=0;exitX=1;exitY=0.5;entryX=0;entryY=0.5;strokeWidth=2.7;endArrow=open;endSize=9;strokeColor='+color+';')
    ET.SubElement(cell,'mxGeometry',relative='1',**{'as':'geometry'})
def end():
    c.save()
    ET.indent(file)
    ET.ElementTree(file).write('diagrams/'+chart+'.drawio',encoding='utf8',xml_declaration=True)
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
start('system',1200,1515)
for j,(title,col,bg,cards) in enumerate(lanes):
    top=j*183+3
    tag='lane'+str(j+1)
    box(tag,3,top,1194,172,'none',bg,[])
    box(tag+'-heading',12,top+4,1165,42,'none','none',[(title,22,col,True)],off=12)
    for k,(t,a,b) in enumerate(cards):
        id=tag+'-'+str(k)
        box(id,22+k*298,top+50,262,107,col,white,[(t,24,ink,True),(a,22,muted,False),(b,22,muted,False)],gap=28)
        if k:edge(tag+'-'+str(k-1),id,col)
box('notes',5,1468,1190,41,'none','none',[('* BTC conversion is optional. Strict USD is the default. Verify the replay lookup before use.',22,muted,False)],off=12)
end()
start('retry',1160,436)
box('trace',7,4,1146,42,'none','none',[('FAULT TEST     /     A DUMP WAS WRITTEN BEFORE THE NEXT CHECKPOINT',23,muted,True)],off=5)
for j,(col,tag,cards) in enumerate([
    ('#AE274B','A     /     NEW ID ON RETRY',[('Restore pump','Open in state'),('Write again','New dump ID'),('5 unique IDs','5 writes'),('Counts  3 + 2','Extra alert')]),
    ('#006B5C','B     /     REUSE THE FIRST ALERT WITHIN THE CACHE LIFETIME',[('Restore pump','Open in state'),('Write again','Same dump ID'),('4 unique IDs','5 writes'),('Counts  2 + 2','Cases agree')])]):
    y=58+188*j;prefix='path'+str(j)
    box(prefix+'-title',10,y,1120,37,'none','none',[(tag,22,col,True)],off=4)
    for k,(h,s) in enumerate(cards):
        id=prefix+str(k)
        box(id,12+294*k,y+50,253,111,col,white if k<3 else ('#FFF1F3' if not j else '#ECF9F5'),[(h,26,col if k==3 else ink,True),(s,23,muted,False)],gap=35)
        if k:edge(prefix+str(k-1),id,col)
end()
start('outcomes',1050,365)
data=list(csv.DictReader(open('evidence/weighted-events.csv',encoding='utf8')))
for x,s in [(24,'INSTRUMENT'),(267,'EVENTS BY DATE'),(617,'DETECTED'),(821,'ALERTS MATCHED')]:
    label(x,29,s,19,muted,True,True)
for j,symbol in enumerate(('ICN-BTC','BNT-BTC','EDO-BTC')):
    y=85+j*82
    if j%2==0:
        c.setFillColor(HexColor('#F0F5FA'));c.roundRect(5,H-y-37,1040,74,8,fill=1,stroke=0)
    label(24,y,symbol,26,ink,True,True)
    rows=[r for r in data if r['pair']==symbol]
    hits=[int(s['matched_pumps'])>0 for s in rows]
    for k,h in enumerate(hits):
        x=285+k*78
        c.setLineWidth(2.7);c.setStrokeColor(HexColor('#006E62' if h else '#657C91'))
        c.setFillColor(HexColor('#006E62' if h else '#FFFFFF'))
        c.circle(x,H-y,18,stroke=1,fill=1)
        label(x,y,'+' if h else '-',24,white if h else muted,True)
    label(673,y,str(sum(hits))+' / '+str(len(rows)),27,ink,True)
    m=sum(int(r['matched_pumps']) for r in rows)
    a=sum(int(r['pumps']) for r in rows)
    label(910,y,str(m)+' / '+str(a) if a else 'No alerts',25,ink,True)
label(25,327,'+   Detected             -   Missed             Dates run newest to oldest within each instrument.',21,muted,False,True)
c.save()
