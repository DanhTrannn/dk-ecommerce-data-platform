const {catalog,bi,tests,terms,stale,outdated}=graph.atlas;
const pages={
  architecture:'Kiến trúc hệ thống',business:'Luồng nghiệp vụ',
  lineage:'Truy vết dữ liệu',catalog:'Danh mục bảng',kpi:'Từ điển KPI',
  quality:'Chất lượng dữ liệu',impact:'Phạm vi ảnh hưởng',recovery:'Sự cố và phục hồi',
  health:'Sức khỏe Atlas',code:'Bản đồ mã nguồn'
};
const groups={architecture:'Học hệ thống',lineage:'Dữ liệu',quality:'Kiểm tra và vận hành',health:'Công cụ'};
const nav=(page,key,text,style='')=>'<a class="'+style+'" href="#'+page+'/'+encodeURIComponent(key)+'">'+esc(text)+'</a>';
const source=(key,text,line=0)=>btn(key,esc(text||title(key)),'atlasLink',line);
const card=html=>'<div class="box">'+html+'</div>';
const fold=(label,html)=>'<details><summary>'+esc(label)+'</summary>'+html+'</details>';
const paragraph=text=>'<p>'+esc(text)+'</p>';
const table=(headers,rows)=>'<table><thead><tr>'+headers.map(x=>'<th>'+esc(x)+'</th>').join('')+
  '</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(v=>'<td>'+v+'</td>').join('')+'</tr>').join('')+'</tbody></table>';
const numbered=items=>'<div class="steps">'+items.map((item,i)=>'<div class="box step"><strong>'+(i+1)+'</strong>'+item+'</div>').join('')+'</div>';
const names={},keys=Object.keys(catalog);
for(const key of ids){
  const n=nodes[key];
  names[key]=n.kind+' · '+title(key);
  if(n.kind==='Hàm'||n.kind==='Lớp')names[key]=key;
  if(n.kind==='Staging'||n.kind==='Bronze'){
    const original=catalog['postgres.'+n.name];
    const {columns}=nodes['bronze.'+n.name].spec;
    catalog[key]={...original,columns:Object.fromEntries(columns.map(c=>[c,original.columns[c]]))};
    keys.push(key);
  }
}
const datasets=Object.entries(bi.datasets);
const metrics=datasets.flatMap(([ds,data])=>Object.keys(data.metrics).map(m=>ds+'.'+m));
const singular=ids.filter(k=>k.startsWith('dbt/tests/oltp/'));
const dataKinds=new Set(['ref','live','source','Nguồn OLTP','Nạp']);
const originOf=kind=>{
  if(['ref','live','source','Macro'].includes(kind))return 'SQL / Jinja';
  if(['Nguồn OLTP','Nạp'].includes(kind))return 'TableSpec';
  if(['Chọn','Nhóm','Điều phối','Chờ trước Gold','Sau kiểm thử'].includes(kind))return 'Cấu hình DAG';
  return 'AST Python';
};
const rules=tests.map(([model,column,rule,path,line])=>({models:[model],column,rule,path,line}));
for(const path of singular){
  const models=[...new Set(outgoing[path].filter(e=>dataKinds.has(e[2])).map(e=>e[1]))];
  rules.push({models,rule:nodes[path].name,path,line:1,column:'Liên bảng'});
}
function pick(page,values,key,describe=x=>names[x]||x){
  return '<select aria-label="'+pages[page]+'" data-page="'+page+'">'+values.map(x=>
    '<option value="'+esc(x)+'" '+(x===key?'selected':'')+'>'+esc(describe(x))+'</option>').join('')+'</select>';
}
function tabs(page,items,key){
  return items.map(x=>nav(page,x,x,x===key?'btn picked':'btn')).join('');
}
function studyPage(page,key){
  const group=page==='architecture'?architecture:businesses;
  if(!Object.hasOwn(group,key))key=Object.keys(group)[0];
  const introduction=page==='architecture'?'Bắt đầu với một đơn hàng. Chọn từng tệp để xem mã, rồi dùng nút quay lại của trình duyệt để tiếp tục.':'Chọn một kịch bản để theo dấu điều kiện, thay đổi dữ liệu và điểm cần đối chiếu.';
  return paragraph(introduction)+tabs(page,Object.keys(group),key)+numbered(group[key].map(([name,text,id])=>
    '<h3>'+esc(name)+'</h3>'+paragraph(text)+source(id,nodes[id].route||nodes[id].path+' · '+title(id))+
    ' · '+nav('impact',id,'Ảnh hưởng')+(catalog[id]?' · '+nav('lineage',id,'Truy vết'):'')));
}
function drill(page,key){
  const list=failures;
  const labels=['Dấu hiệu','Phạm vi có thể ảnh hưởng','Điều kiện và cách phục hồi','Kiểm tra sau phục hồi'];
  const i=list[key]&&Number.isInteger(+key)?+key:0;
  const row=list[i],id=row.at(-1);
  const body=row.slice(1,-1).map((value,j)=>'<h2>'+labels[j]+'</h2>'+paragraph(value)).join('')+
    source(id)+' · '+nav('impact',id,'Phân tích ảnh hưởng');
  return pick(page,list.map((_,index)=>String(index)),String(i),x=>list[x][0])+
    card('<h2>'+esc(row[0])+'</h2>'+
      paragraph('Kịch bản giả định · Các bước phục hồi là hướng dẫn kiểm tra thủ công.')+body)+
    nav(page,(i+1)%list.length,'Tiếp theo →','btn');
}

let historical=false;
const viewInputs=ds=>historical&&['inventory','store_inventory'].includes(ds)
  ?['fact_inventory_daily','dim_store','dim_variant','dim_product']:bi.datasets[ds].views;
function dependencyMap(impact,reverse){
  const map=new Map();
  function add(consumer,input,reason){
    const from=reverse?input:consumer,to=reverse?consumer:input;
    if(!map.has(from))map.set(from,[]);
    map.get(from).push([to,reason]);
  }
  for(const [a,b,kind,line] of edges){
    const data=dataKinds.has(kind)&&catalog[a];
    if(data||impact&&kind!=='Import')add(a,b,kind+' · '+originOf(kind)+' L'+line);
  }
  if(impact){
    for(const [model,col,rule,path,line] of tests){
      const key='test:'+model+':'+col+':'+rule;
      names[key]=rule+' · '+col+' · '+title(model);
      add(key,model,path+' L'+line);
    }
    for(const id of ids){
      const parent=id.slice(0,id.lastIndexOf('.'));
      if(nodes[parent]?.kind==='Hàm')add(parent,id,'Hàm lồng · AST');
    }
  }
  for(const [ds] of datasets){
    names['ds:'+ds]='Dataset · '+ds;
    for(const name of viewInputs(ds)){
      const v='view:'+name;
      names[v]='BI · bi_'+name;
      add(v,gold(name),'View theo snapshot · publish_gold');
      if(impact)add(v,publish,'Tạo view · macro');
      add('ds:'+ds,v,'SQL dataset · cấu hình Superset');
    }
  }
  for(const [key,[name,charts]] of Object.entries(bi.dashboards)){
    names['board:'+key]='Dashboard · '+name;
    charts.forEach(([label,ds],i)=>{
      const chart='chart:'+key+':'+i;
      names[chart]='Biểu đồ · '+label;
      add(chart,'ds:'+ds,'Dataset · cấu hình Superset');
      add('board:'+key,chart,'Bố cục · cấu hình Superset');
    });
  }
  return map;
}
function walk(start,map){
  const paths=new Map([[start,[]]]);
  for(const [key,path] of paths){
    for(const [next,via] of map.get(key)||[]){
      if(!paths.has(next))paths.set(next,[...path,[next,via]]);
    }
  }
  paths.delete(start);
  return paths;
}
function family(key){
  const n=nodes[key];
  if(key.startsWith('test:')||n?.path.startsWith('dbt/tests/'))return 'Kiểm tra chất lượng';
  if(!n)return 'Báo cáo BI';
  if(catalog[key])return n.kind==='Gold'?({dim:'Dimension',fact:'Fact',mart:'Mart'}[n.name.split('_')[0]]||'Gold'):n.kind;
  if(n.path.startsWith('airflow/'))return 'Điều phối và nạp';
  if(n.path.startsWith('services/'))return 'Ứng dụng';
  return 'Mã nguồn khác';
}
function pathsPanel(start,results,impact){
  const buckets={};
  for(const [key,path] of results){
    const group=family(key);
    (buckets[group]??=[]).push([key,path]);
  }
  return Object.entries(buckets).map(([label,items])=>fold(label+' · '+items.length,items.map(([key,path])=>{
    const trail=[esc(names[start]),...path.map(([id,reason])=>'<small> → '+esc(reason)+' → </small>'+esc(names[id]))];
    const target=nodes[key]?source(key,'Mở mã'):key.startsWith('test:')?nav('quality','','Xem kiểm tra'):source(key.startsWith('view:')?publish:'retail','Cấu hình');
    return card('<h3>'+esc(names[key])+'</h3>'+paragraph(path.length===1?'Trực tiếp':'Gián tiếp · '+path.length+' liên kết')+
      trail.join('')+'<p>'+target+(catalog[key]?' · '+nav(impact?'impact':'lineage',key,'Chọn làm điểm đầu'):'')+'</p>');
  }).join(''))).join('')||paragraph('Chưa tìm thấy đường phụ thuộc trong phạm vi đã quét.');
}
function linksFor(key){
  return '<div class="row">'+source(key,'Mở mã nguồn')+['catalog','lineage','impact','quality'].map(page=>
    nav(page,key,pages[page],'btn')).join('')+'</div>';
}
function inspect(page,key){
  const impact=page==='impact';
  const map=dependencyMap(impact,true);
  const choices=impact?ids:[...keys,...Object.keys(names).filter(id=>!nodes[id]&&['chart:','board:','ds:','view:'].some(prefix=>id.startsWith(prefix)))];
  if(!choices.includes(key))key='postgres.orders';
  const downstream=walk(key,map);
  const upstream=impact?null:walk(key,dependencyMap(false,false));
  const tasks=(incoming[key]||[]).filter(e=>e[2]==='Chọn').map(e=>source(e[0],e[0])).join(' · ');
  const spec=catalog[key]&&nodes['bronze.'+title(key)]?.spec;
  const load=spec?source(dag('init'))+' · '+source(dag(spec.full?'full_daily':'incremental_daily'))+' · '+
    source('tasks.oltp.staging_'+(spec.full?'full':'incremental'))+' · '+source(extract):'';
  const runs=[tasks,load].filter(Boolean).join(' · ');
  const connected=impact?[]:edges.filter(([a,b,kind])=>dataKinds.has(kind)&&(a===key||b===key)).map(([a,b,kind,line])=>
    '<p>'+source(a,names[a]+' · L'+line,line)+' ← '+esc(names[b])+' <small>'+esc(kind)+' · '+originOf(kind)+'</small></p>');
  return pick(page,choices,key)+card('<h2>'+esc(names[key])+'</h2>'+(catalog[key]?linksFor(key):nodes[key]?source(key):source(key.startsWith('view:')?publish:'retail','Mã cấu hình'))+
    (runs?'<p>Điều phối · '+runs+'</p>':'')+
    (connected.length?fold('Xem dòng tham chiếu trực tiếp',connected.join('')):'')+
    '<label><input style="width:auto" type="checkbox" id="historyMode" '+(historical?'checked':'')+'> Superset chốt lịch sử tồn kho</label>')+
    (impact?paragraph('Phụ thuộc tĩnh chỉ gợi ý nơi cần kiểm tra. Bỏ qua import đơn thuần. Đường ngắn nhất đến từng đích không chứng minh dữ liệu sai hay cần chạy lại.'):
      '<h2>Truy ngược · '+upstream.size+'</h2>'+pathsPanel(key,upstream,false))+
    '<h2>'+(impact?'Có thể bị ảnh hưởng':'Truy xuôi')+' · '+downstream.size+'</h2>'+pathsPanel(key,downstream,impact);
}
const columnNotes={
  order_id:'Khóa đơn hàng',order_number:'Mã đơn hiển thị',customer_id:'Khách hàng',created_at:'Thời điểm tạo',
  updated_at:'Lần cập nhật gần nhất',paid_at:'Thời điểm thanh toán',completed_at:'Thời điểm hoàn tất',
  order_date:'Ngày đặt theo giờ Việt Nam',revenue_date:'Ngày nghiệp vụ doanh thu',status:'Trạng thái nghiệp vụ',
  total_vnd:'Tổng tiền đơn gồm phí giao hàng',subtotal_vnd:'Tiền hàng trước giảm',discount_amount_vnd:'Mức giảm của đơn',
  shipping_fee_vnd:'Phí giao, tách khỏi doanh thu hàng hóa',checkout_idempotency_key:'Khóa chống lặp yêu cầu đặt hàng',
  _is_deleted:'Dòng đã xóa mềm',_deleted_at:'Thời điểm phát hiện xóa',_ingested_at:'Mốc nạp truyền tới tầng sau',
  channel:'Kênh đặt hàng',store_id:'Cửa hàng',variant_id:'Biến thể sản phẩm',quantity_delta:'Lượng thay đổi có dấu',
  amount_vnd:'Số tiền giao dịch',cost_price_vnd:'Giá vốn',refund_vnd:'Tiền hoàn thành công',on_hand:'Lượng hàng tại kho'
};
function columnNote(c){
  if(columnNotes[c]||terms[c])return columnNotes[c]||terms[c];
  const [base,suffix]=[c.slice(0,c.lastIndexOf('_')),c.split('_').at(-1)];
  const prefix={id:'Mã',key:'Khóa',at:'Thời điểm',vnd:'Giá trị VND',snapshot:'Giá trị lưu tại giao dịch',date:'Ngày'};
  return prefix[suffix]?prefix[suffix]+' · '+base:'Chưa có chú giải riêng';
}
function dictionary(key){
  if(!keys.includes(key))key='postgres.orders';
  const info=catalog[key],n=nodes[key],spec=nodes['bronze.'+n.name]?.spec;
  const root=catalog['postgres.'+n.name];
  const domains=[
    [/inventory|inbound/,'Kho và nhập hàng'],[/return|refund/,'Đổi trả và hoàn tiền'],
    [/delivery|shipment|fulfilment/,'Giao vận'],[/review/,'Đánh giá'],[/coupon/,'Khuyến mãi'],
    [/customer|wishlist/,'Khách hàng'],[/order|payment|cart|sales|pos/,'Bán hàng'],
    [/categor|product|variant/,'Sản phẩm'],[/store|cit(y|ies)|staff/,'Mạng lưới bán lẻ']
  ];
  const domain=domains.find(([pattern])=>pattern.test(n.name))?.[1]||'Tham chiếu';
  const mode=spec?(spec.full?'Nạp toàn bộ danh mục, ghi đè Bronze. Khóa vắng khỏi nguồn sẽ biến mất sau nạp.':
    'Trích tăng dần theo '+spec.cursor+' · Bronze upsert, Silver merge. Đọc lùi một kỳ, replay phần cũ hơn. Sync đối chiếu khóa, giữ dấu xóa đến purge.')+
    (spec.full?'':spec.cursor==='updated_at'?' Theo dõi cả cập nhật.':' Theo dõi dòng phát sinh theo thời điểm tạo.') :
    (n.kind==='PostgreSQL'?'Chưa chọn để nạp từ PostgreSQL.':files[n.path].includes("materialized='incremental'")?'Merge tăng dần theo khóa.':'Dựng lại toàn bảng theo cấu hình Gold.');
  const grain=info.pk||spec?.pk||({mart_inventory_current:'location_type, store_key, variant_key',mart_inventory_health_daily:'inventory_date, location_type, store_key, category_key'})[n.name];
  const rows=Object.entries(info.columns).map(([c,expr])=>{
    const fk=(root||info).fk[c];
    return [esc(c),esc(columnNote(c))+(fk?' → '+nav('catalog','postgres.'+fk[0],fk.join('.')):''),
      '<code>'+esc(expr)+'</code>'+(spec&&n.kind==='PostgreSQL'&&!spec.columns.includes(c)?'<br>Loại khi nạp':'')];
  });
  return pick('catalog',keys,key)+card('<small>'+domain+' · '+family(key)+'</small><h2>'+esc(names[key])+'</h2>'+linksFor(key)+
    paragraph((root?'Một dòng theo khóa nguồn ':'Một dòng theo khóa hoặc nhóm ')+(grain||'chưa xác định'))+paragraph(mode)+
    (spec?source('bronze.'+n.name,'TableSpec')+' · '+source('postgres.'+n.name,'DDL gốc'):'')+
    '<h2>Cột và quan hệ</h2>'+paragraph('Staging và Bronze liệt kê cột nghiệp vụ theo cấu hình nguồn. Kiểu dữ liệu và FK tham chiếu DDL gốc.')+
    table(['Cột','Ý nghĩa / tham chiếu','Khai báo hoặc biểu thức'],rows));
}
function ruleCard(r){
  const [dimension,condition]=ruleText[r.rule]||['Chưa phân loại','Đọc điều kiện vi phạm trong mã kiểm tra.'];
  return card('<small>'+dimension+'</small><h3>'+esc(r.rule+' · '+r.column)+'</h3>'+paragraph(condition)+
    r.models.map(m=>nav('catalog',m,title(m),'btn')).join('')+' '+source(r.path,'Khai báo L'+r.line,r.line)+
    metrics.filter(m=>viewInputs(m.split('.')[0]).some(v=>r.models.includes(gold(v)))).map(m=>nav('kpi',m,m,'btn')).join('')+
    (r.rule==='matches_bronze'?' · '+source('dbt/tests/generic/matches_bronze.sql','SQL'):''));
}
function quality(key){
  if(!keys.includes(key))key='';
  const list=rules.filter(r=>!key||r.models.includes(key));
  const dimensions=['Đầy đủ','Duy nhất','Hợp lệ','Nhất quán','Chính xác','Kịp thời'];
  const coverage=keys.filter(k=>['Gold','Silver'].includes(nodes[k].kind)).map(k=>{
    const matches=rules.filter(r=>r.models.includes(k));
    return [nav('quality',k,title(k)),...dimensions.map(d=>{
      const count=matches.filter(r=>ruleText[r.rule]?.[0]===d).length;
      return count||'—';
    })];
  });
  const gaps=keys.filter(k=>['Gold','Silver'].includes(nodes[k].kind)&&!rules.some(r=>r.models.includes(k)));
  return pick('quality',['',...keys],key,k=>k?names[k]:'Tất cả bảng')+
    paragraph('Phạm vi gồm YAML Silver, Gold và SQL kiểm tra liên bảng. Vi phạm mức error làm task dbt tương ứng thất bại và chặn publish phụ thuộc. Đây là khai báo tĩnh. Chưa đo độ đúng thực tế hay độ trễ.')+
    source('tasks.dbt.gold_task_group','Xem gate công bố')+' · '+source('lakehouse.oltp.reconcile.reconcile_table','Đối soát nguồn lúc init')+
    fold('Ma trận kiểm tra theo model',paragraph('Số phép kiểm trực tiếp được phát hiện theo từng chiều. Dấu — nghĩa là chưa xác minh được quy tắc trong phạm vi quét.')+
      table(['Model',...dimensions],coverage))+
    fold('Model chưa thấy test trực tiếp · '+gaps.length,gaps.map(k=>nav('catalog',k,title(k),'btn')).join(''))+
    '<h2>'+list.length+' phép kiểm liên quan</h2>'+list.map(ruleCard).join('');
}
function kpi(key){
  if(!metrics.includes(key))key='sales.net_revenue_vnd';
  const [ds,col]=key.split('.'),data=bi.datasets[ds];
  const [name,formula]=data.metrics[col];
  const models=viewInputs(ds).map(gold);
  const charts=Object.values(bi.dashboards).flatMap(([board,items])=>items.filter(([,d,m])=>d===ds&&m.includes(col)).map(([label])=>board+' · '+label));
  const relevant=rules.filter(r=>r.models.some(m=>models.includes(m)));
  const upstream=new Set();
  const inputs=dependencyMap(false,false);
  for(const model of models){
    for(const input of walk(model,inputs).keys()){
      if(nodes[input]?.kind==='PostgreSQL')upstream.add(input);
    }
  }
  const revenue=['sales','refunds','products','product_analysis'].includes(ds);
  return pick('kpi',metrics,key,k=>{
    const [d,c]=k.split('.');
    return d+' · '+bi.datasets[d].metrics[c][0];
  })+card('<h2>'+esc(name)+'</h2>'+paragraph(ds+' · '+col+' · Mốc thời gian '+data.date)+
    '<code>'+esc(formula)+'</code>'+paragraph(formula.includes('NULLIF')?'Mẫu số bằng 0 cho kết quả NULL.':'Đọc biểu thức bên trên để xác định cách tổng hợp. SUM bỏ qua NULL và trả NULL nếu không có giá trị.')+
    (revenue?paragraph('Ngày ghi nhận là ngày muộn hơn giữa hoàn tất và thanh toán theo giờ Việt Nam. Tiền hàng loại phí giao. Hoàn thành công của đơn đã ghi nhận làm giảm doanh thu ở ngày hoàn.'):'')+
    (key==='sales.net_revenue_vnd'?paragraph('Ví dụ: 1.000.000 tiền hàng − 100.000 giảm giá = 900.000 VND. Nếu hoàn 200.000 vào tháng sau, tháng sau ghi −200.000 và lũy kế còn 700.000 VND.'):'')+
    models.map(m=>'<h3>'+source(m)+'</h3><code>'+esc(catalog[m]?.columns[col]||'Xem thành phần công thức trong SQL và cấu hình dataset')+'</code>'+linksFor(m)).join('')+
    fold('Nguồn ở cấp bảng của model',Array.from(upstream,m=>nav('catalog',m,title(m),'btn')).join('')||'Chưa xác định')+
    '<h2>Biểu đồ gọi chỉ số</h2>'+paragraph(charts.join(' • ')||'Chưa thấy tham chiếu metric trực tiếp')+source('retail','Cấu hình Superset'))+
    fold('Kiểm tra liên quan tới model · '+relevant.length,paragraph('Cần xem điều kiện SQL để xác định KPI nào được đối soát trực tiếp.')+relevant.map(ruleCard).join(''));
}
function health(){
  const fn=ids.filter(k=>['API','Hàm'].includes(nodes[k].kind));
  const linked=new Set(edges.filter(e=>dataKinds.has(e[2])).map(e=>e[0]));
  const missing=keys.filter(k=>nodes[k].kind!=='PostgreSQL'&&!linked.has(k));
  const broken=edges.filter(([a,b])=>!nodes[a]||!nodes[b]);
  const stats=[
    ['Tệp nhúng / đã chọn',Object.keys(files).length+' / '+graph.atlas.discovered],
    ['Hàm có giải thích',fn.filter(k=>nodes[k].purpose&&nodes[k].steps?.length).length+' / '+fn.length],
    ['Hướng dẫn biên soạn',fn.filter(k=>nodes[k].authored).length+' / '+fn.length],
    ['Lời gọi ngoài hoặc chưa phân giải',ids.reduce((s,k)=>s+(nodes[k].other?.length||0),0)],
    ['Dashboard trong cấu hình',Object.keys(bi.dashboards).length],
    ['Vị trí biểu đồ kể cả thẻ kỳ BI',Object.values(bi.dashboards).reduce((n,board)=>n+board[1].length,0)],
    ['Cạnh hỏng trong bản dựng',broken.length],
    ['Model chưa thấy nguồn đầu vào',missing.length],
    ['Hàm thay đổi hoặc thiếu mốc',stale.length],
    ['Cấu hình Superset đã đổi',outdated.length]
  ];
  return paragraph('Đo trên bản HTML tại lúc dựng. Chạy build.py rồi check.py để đối chiếu workspace. Mốc mã chỉ phát hiện thay đổi, chưa chứng nhận độ đúng của lời giải thích.')+
    '<div class="grid">'+stats.map(([name,n])=>card('<small>'+name+'</small><h2>'+n+'</h2>')).join('')+'</div>'+
    fold('Cần duyệt lại',stale.map(k=>source(k)).join(' · ')+esc(outdated.join(', ')))+
    fold('Thiếu đầu vào tĩnh',missing.map(k=>source(k)).join(' · '))+
    fold('Nguồn quan hệ',table(['Quan hệ','Bằng chứng','Số cạnh'],[...new Set(edges.map(e=>e[2]))].map(type=>[type,originOf(type),edges.filter(e=>e[2]===type).length])));
}
function showPage(){
  let [page,value='']=location.hash.slice(1).split('/');
  let key='';
  try{key=decodeURIComponent(value)}catch{key=''}
  if(!Object.hasOwn(pages,page))page='architecture';
  if(page==='code'){
    location.replace('#'+encodeURIComponent(JSON.stringify([flow,current||'tasks.oltp.staging_full',0])));
    return;
  }
  $('menu').innerHTML=Object.entries(pages).map(([id,label])=>
    (groups[id]?'<small>'+groups[id]+'</small>':'')+nav(id,'',label,id===page?'active':'')).join('');
  const views={architecture:studyPage,business:studyPage,recovery:drill,lineage:inspect,impact:inspect,
    catalog:()=>dictionary(key),quality:()=>quality(key),kpi:()=>kpi(key),health};
  $('study').innerHTML='<span class="label">'+esc(groups[page]||'D&K · Code Atlas')+'</span><h1>'+pages[page]+'</h1>'+
    (outdated.length?paragraph('Cấu hình BI đã thay đổi. Chạy export_bi.py rồi dựng lại Atlas trước khi dùng quan hệ Superset.'):'')+views[page](page,key);
  window.scrollTo(0,0);
}
$('study').onchange=e=>{
  const input=e.target;
  if(input.dataset.page)location.hash=input.dataset.page+'/'+encodeURIComponent(input.value);
  if(input.id==='historyMode'){historical=input.checked;showPage()}
};
$('home').onclick=()=>{location.hash='architecture'};
