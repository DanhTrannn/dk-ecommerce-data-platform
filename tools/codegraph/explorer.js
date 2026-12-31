const {catalog,bi,tests,terms,stale,outdated}=graph.atlas;
const pages={
  architecture:'Kiến trúc hệ thống',business:'Luồng nghiệp vụ',
  catalog:'Danh mục bảng',kpi:'Từ điển KPI',
  quality:'Chất lượng dữ liệu',impact:'Phạm vi ảnh hưởng',recovery:'Sự cố và phục hồi',
  health:'Sức khỏe Atlas',code:'Bản đồ mã nguồn'
};
const groups={architecture:'Học hệ thống',catalog:'Dữ liệu',quality:'Kiểm tra và vận hành',health:'Công cụ'};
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
    ' · '+nav('impact',id,'Ảnh hưởng')+(catalog[id]?' · '+nav('catalog',id,'Danh mục bảng'):'')));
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
      trail.join('')+'<p>'+target+(catalog[key]?' · '+nav('impact',key,'Chọn làm điểm đầu'):'')+'</p>');
  }).join(''))).join('')||paragraph('Chưa tìm thấy đường phụ thuộc trong phạm vi đã quét.');
}
function linksFor(key){
  return '<div class="row">'+source(key,'Mở mã nguồn')+['catalog','impact','quality'].map(page=>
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
const kpiCategories=[
  {id:'revenue',label:'Doanh thu & Lợi nhuận',datasets:['sales','products','product_analysis','profit_bridge','refunds']},
  {id:'orders',label:'Đơn hàng & POS',datasets:['orders','cancellations','pos','store_pos']},
  {id:'delivery',label:'Giao vận & Tồn đọng',datasets:['delivery','backlog']},
  {id:'inventory',label:'Tồn kho',datasets:['inventory','stock_health','store_inventory','store_stock_health']},
  {id:'customer',label:'Khách hàng & Khuyến mãi',datasets:['customers','cohort','coupons']},
  {id:'aftersales',label:'Đổi trả & Đánh giá',datasets:['returns','reviews']},
  {id:'ops',label:'Vận hành nền tảng',datasets:['lakehouse_layers','gold_marts','bronze_health','gold_snapshots']}
];
const kpiScope={
  sales:'Toàn chuỗi · Bán lẻ',
  products:'Theo từng sản phẩm',
  product_analysis:'Phân tích sản phẩm',
  profit_bridge:'Cầu nối lợi nhuận',
  refunds:'Hoàn tiền toàn chuỗi',
  orders:'Toàn chuỗi · Đơn đặt',
  cancellations:'Đơn đã hủy',
  pos:'Bán tại cửa hàng (POS)',
  store_pos:'Cửa hàng của tôi · POS',
  delivery:'Toàn chuỗi · Giao vận',
  backlog:'Đơn đang tồn đọng',
  inventory:'Toàn chuỗi · Tồn kho',
  stock_health:'Toàn chuỗi · Hết hàng',
  store_inventory:'Cửa hàng của tôi · Tồn kho',
  store_stock_health:'Cửa hàng của tôi · Hết hàng',
  cohort:'Nhóm khách theo tháng mua đầu',
  customers:'Hành vi khách hàng',
  coupons:'Hiệu quả mã giảm giá',
  returns:'Đổi trả sản phẩm',
  reviews:'Đánh giá của khách',
  lakehouse_layers:'Hạ tầng · Các tầng dữ liệu',
  gold_marts:'Hạ tầng · Bảng báo cáo',
  bronze_health:'Hạ tầng · Dữ liệu thô',
  gold_snapshots:'Hạ tầng · Phiên bản bảng'
};
const kpiDateText={
  order_date:'Tính theo ngày khách đặt hàng (giờ Việt Nam).',
  revenue_date:'Tính theo ngày ghi nhận doanh thu: ngày muộn hơn giữa lúc đơn hoàn tất và lúc khách thanh toán xong (giờ Việt Nam). Riêng tiền hoàn tính theo ngày hoàn tiền thành công.',
  request_date:'Tính theo ngày khách gửi yêu cầu đổi hoặc trả hàng (giờ Việt Nam).',
  end_date:'Tính theo ngày kết thúc chuyến giao hàng (giao thành công hoặc giao thất bại, giờ Việt Nam).',
  backlog_date:'Chụp trạng thái đơn chưa hoàn tất vào cuối mỗi ngày (giờ Việt Nam).',
  inventory_date:'Chụp tồn kho cuối mỗi ngày (giờ Việt Nam).',
  cohort_month:'Nhóm khách theo tháng đầu tiên họ có đơn được ghi nhận doanh thu.',
  first_order_date:'Tính theo ngày khách có đơn đầu tiên được ghi nhận doanh thu.',
  review_date:'Tính theo ngày khách gửi đánh giá sản phẩm (giờ Việt Nam).',
  snapshot_date:'Ngày ghi nhận trạng thái hiện tại của hệ thống dữ liệu.'
};
const kpiGuide={
  'sales.net_revenue_vnd':{
    unit:'Triệu VND',
    what:'Số tiền hàng thực thu toàn chuỗi sau khi đã trừ giảm giá và trừ tiền hoàn lại cho khách (chưa gồm phí giao hàng).',
    how:'Doanh thu thuần = Tiền hàng − Giảm giá − Tiền hoàn thành công (của các đơn đã ghi nhận).',
    note:'Ví dụ: Khách mua 1.000.000đ, dùng mã giảm 100.000đ thì ghi nhận 900.000đ. Tháng sau khách trả hàng và được hoàn 200.000đ thì tháng sau ghi giảm 200.000đ, lũy kế còn 700.000đ. Đơn trả tiền xong rồi hủy (chưa từng hoàn tất) không trừ vào doanh thu.'
  },
  'sales.gross_profit_vnd':{
    unit:'Triệu VND',
    what:'Phần tiền còn lại sau khi lấy doanh thu thuần trừ đi giá vốn hàng đã bán (có cộng lại giá vốn nếu hàng trả về kho còn bán được).',
    how:'Lợi nhuận gộp = Doanh thu thuần − (Giá vốn hàng bán − Giá vốn hàng trả đạt kiểm định về kho).',
    note:'Chưa trừ chi phí mặt bằng, lương nhân viên, quảng cáo hay thuế. Nếu một đơn được trả và hoàn tiền toàn bộ (hàng về kho bình thường), lợi nhuận gộp của đơn đó về 0.'
  },
  'sales.recognized_orders':{
    unit:'Đơn hàng',
    what:'Số đơn hàng đã đủ điều kiện ghi nhận vào doanh thu (đã hoàn tất và đã thanh toán xong).',
    how:'Đếm tổng số đơn đủ cả hai điều kiện: hoàn tất giao/bán và thanh toán thành công.',
    note:'Khác với "Số đơn đặt" (gồm cả đơn đang xử lý, đã hủy, giao thất bại). Con số này thường nhỏ hơn hoặc bằng số đơn đặt trong cùng giai đoạn.'
  },
  'products.gross_profit_vnd':{
    unit:'Triệu VND',
    what:'Lợi nhuận gộp tính riêng cho từng sản phẩm hoặc nhóm sản phẩm sau khi trừ giá vốn và tiền hoàn.',
    how:'Lợi nhuận gộp = Doanh thu thuần của sản phẩm − (Giá vốn bán ra − Giá vốn hàng trả về kho).',
    note:'Dùng để so sánh sản phẩm nào thực sự mang lại tiền lãi, không chỉ bán chạy về doanh số. Chưa trừ chi phí quảng cáo hay vận hành.'
  },
  'products.revenue_vnd':{
    unit:'Triệu VND',
    what:'Tiền bán hàng của từng sản phẩm sau khi đã trừ giảm giá phân bổ, chưa trừ tiền hoàn.',
    how:'Tổng tiền hàng của sản phẩm sau khi trừ phần giảm giá từ mã khuyến mãi (không tính phí giao hàng).',
    note:'Nếu muốn xem số thực thu cuối cùng sau khi khách trả hàng/hoàn tiền, hãy xem chỉ số "Doanh thu thuần".'
  },
  'products.product_net_revenue':{
    unit:'Triệu VND',
    what:'Doanh thu thực còn lại của từng sản phẩm sau khi đã trừ giảm giá và trừ tiền hoàn.',
    how:'Doanh thu thuần = Doanh thu sau giảm giá − Tiền hoàn thành công của sản phẩm đó.',
    note:'Là cơ sở để so sánh đóng góp doanh thu thực giữa các sản phẩm và tính biên lợi nhuận gộp.'
  },
  'products.gross_margin':{
    unit:'Phần trăm (%)',
    what:'Cứ 100 đồng doanh thu thuần thì giữ lại được bao nhiêu đồng lợi nhuận gộp trước chi phí vận hành.',
    how:'Biên lợi nhuận gộp = Tổng lợi nhuận gộp ÷ Tổng doanh thu thuần × 100%.',
    note:'Luôn tính từ tổng lãi chia tổng doanh thu (không lấy trung bình cộng % của từng ngày để tránh sai lệch). Khi không có doanh thu thuần, hiển thị trống thay vì 0% để tránh hiểu nhầm.'
  },
  'product_analysis.quantity':{
    unit:'Sản phẩm',
    what:'Tổng số lượng đơn vị sản phẩm đã bán trong các đơn được ghi nhận doanh thu.',
    how:'Cộng dồn số lượng bán ra của từng sản phẩm.',
    note:'Dùng để xem sức mua thực tế theo từng sản phẩm, danh mục hoặc điểm bán.'
  },
  'product_analysis.refund_vnd':{
    unit:'Triệu VND',
    what:'Tổng số tiền đã hoàn lại thành công cho khách theo từng sản phẩm.',
    how:'Cộng dồn các khoản hoàn tiền thành công của những đơn đã ghi nhận doanh thu.',
    note:'Sản phẩm có tiền hoàn cao bất thường thường là dấu hiệu cần kiểm tra lại chất lượng, size hoặc mô tả trên web.'
  },
  'product_analysis.product_net_revenue':{
    unit:'Triệu VND',
    what:'Doanh thu thực còn lại của từng sản phẩm sau khi trừ giảm giá và trừ tiền hoàn.',
    how:'Doanh thu thuần = Doanh thu sau giảm giá − Tiền hoàn thành công.',
    note:'Giúp xếp hạng sản phẩm theo doanh thu thực sự giữ lại được ở từng cửa hàng hoặc kênh bán.'
  },
  'product_analysis.gross_profit_vnd':{
    unit:'Triệu VND',
    what:'Tiền lãi gộp của từng sản phẩm khi phân tích sâu theo danh mục, cửa hàng hoặc tháng.',
    how:'Lợi nhuận gộp = Doanh thu thuần − (Giá vốn bán ra − Giá vốn hàng trả về kho).',
    note:'Chưa trừ chi phí marketing, lương, thuê mặt bằng và thuế.'
  },
  'product_analysis.gross_margin':{
    unit:'Phần trăm (%)',
    what:'Tỷ lệ lợi nhuận gộp thu về trên mỗi đồng doanh thu thuần của từng sản phẩm/nhóm hàng.',
    how:'Biên lợi nhuận gộp = Tổng lợi nhuận gộp ÷ Tổng doanh thu thuần × 100%.',
    note:'Nếu doanh thu thuần bằng 0 (không phát sinh bán hàng hoặc bị hoàn hết), ô số liệu để trống thay vì ghi 0%.'
  },
  'profit_bridge.profit_delta':{
    unit:'Triệu VND',
    what:'Biến động từng bước trong biểu đồ cầu nối đi từ doanh thu ban đầu đến lợi nhuận gộp cuối cùng.',
    how:'1. Doanh thu gốc − 2. Giảm giá − 3. Hoàn tiền − 4. Giá vốn + 5. Giá vốn hàng trả về kho = Lợi nhuận gộp.',
    note:'Giúp nhìn nhanh tiền bị "hao hụt" nhiều nhất ở khâu nào: khuyến mãi giảm giá, khách hoàn tiền hay giá vốn sản phẩm.'
  },
  'refunds.refund_vnd':{
    unit:'Triệu VND',
    what:'Tổng số tiền hoàn lại thành công cho khách trên toàn chuỗi.',
    how:'Cộng dồn các giao dịch hoàn tiền đã hoàn tất của những đơn đã ghi nhận doanh thu.',
    note:'Tiền hoàn được ghi vào ngày hoàn tiền thành công, nên có thể rơi vào tháng sau so với ngày khách mua hàng. Đơn chưa từng hoàn tất mà hủy thì không tính ở đây.'
  },
  'orders.orders':{
    unit:'Đơn hàng',
    what:'Tổng số đơn khách đã đặt trên toàn hệ thống, bất kể đơn đó sau này giao thành công hay bị hủy.',
    how:'Đếm toàn bộ đơn hàng được tạo trong khoảng thời gian đang xem.',
    note:'Con số này phản ánh sức mua đầu vào, bao gồm cả đơn đang xử lý, hoàn tất, đã hủy và giao thất bại.'
  },
  'orders.order_value_vnd':{
    unit:'Triệu VND',
    what:'Tổng giá trị ghi trên các đơn khách đã đặt, đã bao gồm cả phí giao hàng.',
    how:'Cộng tổng tiền thanh toán dự kiến của mọi đơn đặt trong kỳ (kể cả đơn hủy/đang xử lý và phí ship).',
    note:'Lưu ý quan trọng: Đây KHÔNG phải là doanh thu thực nhận. Dùng chỉ số này để xem quy mô đặt hàng; muốn xem tiền thực thu hãy dùng "Doanh thu thuần".'
  },
  'orders.completed_orders':{
    unit:'Đơn hàng',
    what:'Số đơn hàng đã hoàn tất quy trình bán hoặc giao nhận thành công.',
    how:'Đếm số đơn có trạng thái hoàn tất trong nhóm đơn đặt của kỳ đang xem.',
    note:'Được nhóm theo ngày khách đặt hàng nên các đơn mới đặt gần đây có thể vẫn đang ở trạng thái "Đang xử lý".'
  },
  'orders.cancelled_orders':{
    unit:'Đơn hàng',
    what:'Số đơn hàng bị hủy (do khách đổi ý, hết hàng, không xác nhận được...) trong nhóm đơn đặt của kỳ.',
    how:'Đếm số đơn ở trạng thái đã hủy.',
    note:'Nhìn cùng "Số đơn đặt" để biết tỷ lệ hủy đơn có tăng bất thường hay không.'
  },
  'orders.failed_orders':{
    unit:'Đơn hàng',
    what:'Số đơn hàng kết thúc thất bại (chủ yếu do giao hàng không thành công nhiều lần).',
    how:'Đếm số đơn ở trạng thái thất bại.',
    note:'Dùng để theo dõi rủi ro hoàn hàng khi bán online và thanh toán khi nhận hàng (COD).'
  },
  'orders.processing_orders':{
    unit:'Đơn hàng',
    what:'Số đơn hàng vẫn đang trên đường xử lý (chờ xác nhận, đóng gói hoặc đang giao cho khách).',
    how:'Đếm số đơn chưa hoàn tất, chưa hủy và chưa thất bại.',
    note:'Với dữ liệu mới nhất, số này thường cao vì các đơn gần đây chưa kịp giao xong.'
  },
  'cancellations.cancelled_orders':{
    unit:'Đơn hàng',
    what:'Số lượng đơn bị hủy chia theo từng lý do hủy.',
    how:'Đếm số đơn ở trạng thái đã hủy (nếu không ghi lý do thì gom vào nhóm "Chưa rõ").',
    note:'Giúp xác định nguyên nhân hủy đơn lớn nhất (VD: khách đổi ý, hết hàng hay lỗi giao vận) để cải thiện quy trình.'
  },
  'pos.orders':{
    unit:'Đơn hàng',
    what:'Số đơn bán trực tiếp tại quầy cửa hàng (POS) đã được ghi nhận doanh thu.',
    how:'Đếm các đơn POS hoàn tất và đã thanh toán thành công tại tất cả cửa hàng.',
    note:'Không bao gồm các đơn đặt online.'
  },
  'pos.revenue_vnd':{
    unit:'Triệu VND',
    what:'Doanh thu bán hàng trực tiếp tại quầy cửa hàng (POS) sau khi đã trừ giảm giá.',
    how:'Cộng tiền hàng sau giảm giá của các đơn POS đã ghi nhận doanh thu.',
    note:'Dùng để so sánh khung giờ đông khách, hiệu quả bán hàng giữa các chi nhánh và nhân viên quầy.'
  },
  'store_pos.orders':{
    unit:'Đơn hàng',
    what:'Số đơn bán tại quầy (POS) riêng của cửa hàng bạn được phép xem.',
    how:'Đếm số đơn POS hoàn tất và đã thanh toán trong phạm vi chi nhánh được phân quyền.',
    note:'Số liệu tự động giới hạn theo đúng cửa hàng của người đăng nhập (RLS).'
  },
  'store_pos.revenue_vnd':{
    unit:'Triệu VND',
    what:'Doanh thu bán tại quầy (POS) sau giảm giá riêng của cửa hàng bạn được phép xem.',
    how:'Cộng tiền hàng sau giảm giá của các đơn POS thuộc chi nhánh được phân quyền.',
    note:'Số liệu tự động giới hạn theo đúng cửa hàng của người đăng nhập (RLS).'
  },
  'delivery.on_time_rate':{
    unit:'Phần trăm (%)',
    what:'Trong các kiện hàng đã giao thành công, bao nhiêu phần trăm đến tay khách đúng hoặc sớm hơn thời gian cam kết (SLA).',
    how:'Tỷ lệ đúng hạn = Số vận đơn giao đúng hạn ÷ Tổng số vận đơn đã giao thành công × 100%.',
    note:'Mức cam kết (SLA) tính từ ngày đặt đến ngày giao (giờ VN): TP.HCM 4 ngày · Bình Dương, Cần Thơ, Hà Nội 6 ngày · Đà Nẵng, Hải Phòng 8 ngày. Nếu không có vận đơn nào giao xong, để trống thay vì 0%.'
  },
  'delivery.on_time_shipments':{
    unit:'Vận đơn',
    what:'Số kiện hàng giao thành công đúng hoặc sớm hơn số ngày cam kết của thành phố nhận.',
    how:'Đếm các vận đơn giao thành công có số ngày giao ≤ cam kết (TP.HCM 4 ngày, HN/BD/CT 6 ngày, ĐN/HP 8 ngày).',
    note:'Chỉ tính trên các vận đơn giao thành công.'
  },
  'delivery.delivered_shipments':{
    unit:'Vận đơn',
    what:'Tổng số kiện hàng đã được giao thành công tới tay khách hàng (gồm cả đúng hạn lẫn giao trễ).',
    how:'Đếm tất cả vận đơn hoàn tất giao hàng.',
    note:'Là mẫu số để tính "Tỷ lệ giao đúng hạn".'
  },
  'delivery.failed_shipments':{
    unit:'Vận đơn',
    what:'Số kiện hàng giao thất bại (khách không nhận, không liên lạc được, sai địa chỉ...).',
    how:'Đếm các vận đơn kết thúc ở trạng thái giao thất bại.',
    note:'Không tính vào mẫu số của "Tỷ lệ giao đúng hạn" nhưng cần theo dõi sát để giảm chi phí vận chuyển hai chiều.'
  },
  'delivery.late_shipments':{
    unit:'Vận đơn',
    what:'Số kiện hàng vẫn giao thành công tới khách nhưng chậm hơn thời gian cam kết.',
    how:'Giao trễ = Tổng vận đơn đã giao thành công − Số vận đơn giao đúng hạn.',
    note:'Giao trễ làm giảm điểm hài lòng và tăng khả năng khách đánh giá sao thấp.'
  },
  'backlog.backlog_0_4':{
    unit:'Đơn / ngày',
    what:'Trung bình mỗi ngày có bao nhiêu đơn chưa xong (chờ xuất kho hoặc đang giao) có tuổi đơn từ 0 đến 4 ngày.',
    how:'Lấy tổng số đơn tồn nhóm 0–4 ngày qua các ngày đang xem, chia cho số ngày.',
    note:'Đây là nhóm đơn mới bình thường đang nằm trong luồng xử lý tiêu chuẩn.'
  },
  'backlog.backlog_5_8':{
    unit:'Đơn / ngày',
    what:'Trung bình mỗi ngày có bao nhiêu đơn chưa xong đã kéo dài từ 5 đến 8 ngày.',
    how:'Lấy tổng số đơn tồn nhóm 5–8 ngày qua các ngày đang xem, chia cho số ngày.',
    note:'Nhóm đơn cần chú ý theo dõi vì sắp hoặc đã chạm ngưỡng cam kết giao hàng ở nhiều thành phố.'
  },
  'backlog.backlog_9_plus':{
    unit:'Đơn / ngày',
    what:'Trung bình mỗi ngày có bao nhiêu đơn chưa xong đã bị kẹt từ 9 ngày trở lên.',
    how:'Lấy tổng số đơn tồn nhóm từ 9 ngày trở lên, chia cho số ngày đang xem.',
    note:'Đây là nhóm quá hạn nghiêm trọng — cần đội vận hành xử lý ưu tiên ngay để tránh khách hủy đơn hoặc đánh giá xấu.'
  },
  'inventory.stock_value_vnd':{
    unit:'Triệu VND',
    what:'Tổng giá trị tiền hàng đang nằm trong kho và các cửa hàng tại ngày đang xem (tính theo giá vốn).',
    how:'Giá trị tồn = Tổng (Số lượng tồn cuối ngày × Giá vốn hiện tại của từng biến thể).',
    note:'Quan trọng: Không được cộng dồn tồn kho của nhiều ngày lại với nhau. Số này dùng để biết có bao nhiêu vốn đang "đọng" trong hàng tồn.'
  },
  'inventory.out_of_stock_skus':{
    unit:'Mã hàng (SKU)',
    what:'Số lượng mã hàng (vị trí kho/cửa hàng × biến thể màu/size) hiện đang hết sạch hàng (tồn bằng 0).',
    how:'Đếm các cặp vị trí × biến thể có số lượng tồn bằng 0 tại ngày đang xem.',
    note:'Mỗi biến thể màu/size hết ở một cửa hàng được tính là 1 mục cần xử lý bổ sung.'
  },
  'inventory.restock_skus':{
    unit:'Mã hàng (SKU)',
    what:'Số mã hàng cần ưu tiên nhập/chuyển bổ sung vì đã hết hàng hoặc sắp hết trong 2 tuần tới.',
    how:'Đếm các mã có trạng thái "Hết hàng" hoặc "Đủ bán tối đa 14 ngày" (dựa trên tốc độ bán trung bình 28 ngày gần nhất).',
    note:'Nếu một mã không bán được chiếc nào trong 28 ngày qua, hệ thống không tự tính số ngày đủ bán để tránh cảnh báo giả.'
  },
  'stock_health.out_of_stock_rate':{
    unit:'Phần trăm (%)',
    what:'Trong toàn bộ các vị trí × biến thể đang được theo dõi, có bao nhiêu phần trăm đang ở tình trạng hết hàng.',
    how:'Tỷ lệ hết hàng = Số vị trí × SKU hết hàng ÷ Tổng số vị trí × SKU đang theo dõi × 100%.',
    note:'Dùng để theo dõi độ phủ hàng hóa theo ngày, theo kho/cửa hàng và theo danh mục. Không có dữ liệu theo dõi thì để trống.'
  },
  'store_inventory.stock_value_vnd':{
    unit:'Triệu VND',
    what:'Giá trị tiền hàng (theo giá vốn) đang tồn riêng tại cửa hàng bạn được phép xem.',
    how:'Giá trị tồn = Tổng (Số lượng tồn cuối ngày × Giá vốn hiện tại) tại đúng chi nhánh được phân quyền.',
    note:'Chỉ xem trạng thái tại ngày chốt/hiện tại, không cộng dồn nhiều ngày. Tự động lọc theo cửa hàng (RLS).'
  },
  'store_stock_health.out_of_stock_rate':{
    unit:'Phần trăm (%)',
    what:'Tỷ lệ hết hàng riêng tại cửa hàng bạn được phép xem.',
    how:'Tỷ lệ hết hàng = Số SKU hết hàng ÷ Tổng số SKU đang theo dõi tại cửa hàng × 100%.',
    note:'Tự động giới hạn theo đúng chi nhánh của người đăng nhập (RLS).'
  },
  'cohort.retention_rate':{
    unit:'Phần trăm (%)',
    what:'Trong nhóm khách hàng bắt đầu mua lần đầu ở cùng một tháng, bao nhiêu phần trăm quay lại mua tiếp ở các tháng sau.',
    how:'Tỷ lệ hoạt động = Số khách quay lại mua trong tháng tương đối ÷ Tổng số khách ban đầu của nhóm tháng 0 × 100%.',
    note:'Ở tháng 0 (tháng mua đầu tiên) tỷ lệ luôn là 100%. Chỉ số này giảm chậm chứng tỏ khách hàng trung thành tốt.'
  },
  'customers.repeat_rate':{
    unit:'Phần trăm (%)',
    what:'Trong các khách đã từng mua hàng, có bao nhiêu phần trăm quay lại mua từ 2 đơn trở lên.',
    how:'Tỷ lệ mua lặp lại = Số khách có từ 2 đơn ghi nhận trở lên ÷ Tổng số khách đã mua × 100%.',
    note:'Dùng để đánh giá chất lượng giữ chân khách hàng theo từng giai đoạn thu hút khách mới.'
  },
  'coupons.orders':{
    unit:'Đơn hàng',
    what:'Tổng số đơn đặt hàng có áp dụng mã giảm giá (gồm cả đơn sau này bị hủy hoặc chưa hoàn tất).',
    how:'Đếm mọi đơn hàng được tạo có gắn mã khuyến mãi.',
    note:'So sánh với "Số đơn ghi nhận dùng coupon" để biết bao nhiêu đơn dùng mã thực sự thành công.'
  },
  'coupons.recognized_orders':{
    unit:'Đơn hàng',
    what:'Số đơn có dùng mã giảm giá và đã hoàn tất ghi nhận doanh thu.',
    how:'Đếm các đơn dùng coupon đủ điều kiện hoàn tất và thanh toán thành công.',
    note:'Phản ánh số lượt mã khuyến mãi thực sự chuyển đổi thành doanh thu.'
  },
  'coupons.discount_vnd':{
    unit:'Triệu VND',
    what:'Tổng số tiền giảm giá ghi nhận trên mọi đơn đặt có dùng coupon (cả đơn thành công và đơn hủy).',
    how:'Cộng dồn số tiền giảm từ mã khuyến mãi của mọi đơn đặt.',
    note:'Dùng để theo dõi tổng mức ngân sách khuyến mãi khách đã áp dụng lúc đặt hàng.'
  },
  'coupons.recognized_discount_vnd':{
    unit:'Triệu VND',
    what:'Số tiền giảm giá thực sự đã chi ra trên các đơn hàng thành công.',
    how:'Cộng tiền giảm từ coupon chỉ tính các đơn đã hoàn tất ghi nhận doanh thu.',
    note:'Đây là chi phí khuyến mãi thực tế ảnh hưởng trực tiếp tới doanh thu thuần.'
  },
  'coupons.cancelled_discount_vnd':{
    unit:'Triệu VND',
    what:'Số tiền giảm giá trên các đơn dùng coupon nhưng sau đó bị hủy.',
    how:'Cộng tiền giảm từ coupon của những đơn đã hủy.',
    note:'Giúp tách bạch rõ phần giảm giá "ảo" (chưa mất tiền thật) ra khỏi chi phí khuyến mãi thực tế.'
  },
  'returns.quantity':{
    unit:'Sản phẩm',
    what:'Tổng số lượng sản phẩm mà khách gửi yêu cầu đổi hoặc trả lại.',
    how:'Cộng số lượng mặt hàng trong các yêu cầu đổi/trả phát sinh theo ngày yêu cầu.',
    note:'Dùng để phát hiện sản phẩm hoặc biến thể (màu/size) bị đổi trả nhiều nhất.'
  },
  'reviews.reviews':{
    unit:'Lượt đánh giá',
    what:'Tổng số lượt đánh giá sản phẩm khách đã gửi.',
    how:'Đếm số đánh giá trong khoảng thời gian đang xem.',
    note:'Đi kèm điểm trung bình để biết mức độ tin cậy của điểm số (nhiều lượt đánh giá thì độ tin cậy cao hơn).'
  },
  'reviews.rating_1':{
    unit:'Lượt đánh giá',
    what:'Số lượt khách chấm 1 sao (rất không hài lòng).',
    how:'Đếm tổng số đánh giá ở mức 1 sao.',
    note:'Nên đối chiếu thêm với việc đơn hàng đó có bị giao trễ hay không.'
  },
  'reviews.rating_2':{
    unit:'Lượt đánh giá',
    what:'Số lượt khách chấm 2 sao (không hài lòng).',
    how:'Đếm tổng số đánh giá ở mức 2 sao.',
    note:'Nhóm đánh giá thấp cần xem phản hồi chi tiết để cải thiện chất lượng hoặc dịch vụ giao.'
  },
  'reviews.rating_3':{
    unit:'Lượt đánh giá',
    what:'Số lượt khách chấm 3 sao (mức trung bình).',
    how:'Đếm tổng số đánh giá ở mức 3 sao.',
    note:'Thường là khách hài lòng cơ bản nhưng có điểm chưa như kỳ vọng (size, giao chậm nhẹ...).'
  },
  'reviews.rating_4':{
    unit:'Lượt đánh giá',
    what:'Số lượt khách chấm 4 sao (hài lòng).',
    how:'Đếm tổng số đánh giá ở mức 4 sao.',
    note:'Kết hợp với mức 5 sao để theo dõi tỷ lệ khách hài lòng chung.'
  },
  'reviews.rating_5':{
    unit:'Lượt đánh giá',
    what:'Số lượt khách chấm 5 sao (rất hài lòng).',
    how:'Đếm tổng số đánh giá ở mức 5 sao.',
    note:'Thể hiện trải nghiệm mua hàng và giao nhận tốt.'
  },
  'reviews.avg_rating':{
    unit:'Sao (1–5)',
    what:'Điểm đánh giá trung bình của khách hàng trên thang điểm từ 1 đến 5 sao.',
    how:'Điểm TB = (Tổng tất cả số sao của từng lượt đánh giá) ÷ Tổng số lượt đánh giá.',
    note:'Tính theo trọng số từng lượt đánh giá (không lấy trung bình cộng của trung bình ngày). Chưa có lượt đánh giá nào thì để trống.'
  },
  'lakehouse_layers.table_count':{
    unit:'Bảng',
    what:'Số lượng bảng dữ liệu hiện có trong từng tầng của kho dữ liệu (staging, bronze, silver, gold).',
    how:'Đếm số bảng tồn tại trong từng tầng lưu trữ.',
    note:'Chỉ số dành cho quản trị viên kỹ thuật theo dõi cấu trúc hệ thống, không phải KPI kinh doanh.'
  },
  'gold_marts.mart_count':{
    unit:'Bảng báo cáo',
    what:'Số bảng tổng hợp (Gold mart) đang sẵn sàng phục vụ dashboard.',
    how:'Đếm số mart hiện diện trong danh sách 14 bảng báo cáo chuẩn của hệ thống.',
    note:'Chỉ số này chỉ xác nhận bảng có tồn tại; để xem lần cập nhật gần nhất hãy kiểm tra lịch chạy Airflow.'
  },
  'bronze_health.live_rows':{
    unit:'Dòng dữ liệu',
    what:'Số bản ghi đang còn hiệu lực (chưa bị đánh dấu xóa) tại tầng dữ liệu thô Bronze.',
    how:'Cộng tổng số dòng đang hoạt động ở các bảng nguồn đã nạp vào kho.',
    note:'Dùng cho đội kỹ thuật đối chiếu độ khớp số lượng với database bán hàng gốc.'
  },
  'bronze_health.deleted_rows':{
    unit:'Dòng dữ liệu',
    what:'Số bản ghi đã bị xóa ở hệ thống nguồn và đang được giữ lại dấu "xóa mềm" trong kho dữ liệu.',
    how:'Cộng tổng số dòng đang mang cờ đã xóa ở tầng Bronze.',
    note:'Các dòng này vẫn được lưu giữ để truy vết lịch sử cho tới khi chạy quy trình dọn cứng định kỳ.'
  },
  'gold_snapshots.snapshot_count':{
    unit:'Phiên bản',
    what:'Số phiên bản lịch sử (snapshot) đang được lưu giữ cho các bảng báo cáo Gold.',
    how:'Đếm số snapshot còn lưu trên Iceberg tại thời điểm kiểm tra.',
    note:'Quá trình bảo trì định kỳ sẽ dọn các phiên bản cũ hơn 7 ngày để tối ưu dung lượng.'
  }
};
const kpiState={cat:'all',q:''};
function kpiCategoryOf(ds){
  return kpiCategories.find(c=>c.datasets.includes(ds))||kpiCategories[0];
}
function kpiListHtml(selected){
  const q=kpiState.q.trim().toLowerCase();
  const cat=kpiState.cat;
  const filtered=metrics.filter(k=>{
    const [d,c]=k.split('.');
    const meta=kpiCategoryOf(d);
    if(cat!=='all'&&meta.id!==cat)return false;
    if(!q)return true;
    const [nm]=bi.datasets[d].metrics[c];
    const scope=kpiScope[d]||d;
    const g=kpiGuide[k]||{};
    return (nm+' '+scope+' '+meta.label+' '+k+' '+(g.what||'')).toLowerCase().includes(q);
  });
  const countEl=$('kpiCount');
  if(countEl)countEl.textContent=filtered.length+' / '+metrics.length+' chỉ số';
  if(!filtered.length)return '<small class="mute" style="padding:8px 4px">Không tìm thấy chỉ số phù hợp.</small>';
  return filtered.map(k=>{
    const [d,c]=k.split('.');
    const [nm]=bi.datasets[d].metrics[c];
    return '<a class="kpi-item'+(k===selected?' on':'')+'" href="#kpi/'+encodeURIComponent(k)+'"><strong>'+esc(nm)+'</strong><small>'+esc(kpiScope[d]||d)+'</small></a>';
  }).join('');
}
function kpi(page,key){
  if(!metrics.includes(key))key='sales.net_revenue_vnd';
  const [ds,col]=key.split('.'),data=bi.datasets[ds];
  const [name,formula]=data.metrics[col];
  const cat=kpiCategoryOf(ds);
  const guide=kpiGuide[key]||{unit:'',what:'Chưa có mô tả nghiệp vụ riêng.',how:formula,note:''};
  const scope=kpiScope[ds]||ds;
  const dateDesc=kpiDateText[data.date]||('Tính theo trường thời gian '+data.date+'.');
  const models=viewInputs(ds).map(gold);
  const boards=Object.entries(bi.dashboards).filter(([,[,items]])=>items.some(([,d,m])=>d===ds&&m.includes(col)));
  const catPills='<button class="kpi-cat'+(kpiState.cat==='all'?' on':'')+'" data-kpi-cat="all">Tất cả ('+metrics.length+')</button>'+
    kpiCategories.map(c=>{
      const n=metrics.filter(m=>c.datasets.includes(m.split('.')[0])).length;
      return '<button class="kpi-cat'+(kpiState.cat===c.id?' on':'')+'" data-kpi-cat="'+c.id+'">'+esc(c.label)+' ('+n+')</button>';
    }).join('');
  const intro=paragraph('Chọn chỉ số bên trái để đọc ý nghĩa, cách tính bằng tiếng Việt dễ hiểu và nơi hiển thị trên dashboard. Phần kỹ thuật (SQL, bảng nguồn, kiểm tra dữ liệu) được gấp gọn ở dưới.');
  const side='<div class="kpi-side">'+
    '<input id="kpiSearch" class="kpi-search" type="search" value="'+esc(kpiState.q)+'" placeholder="Tìm chỉ số (vd: doanh thu, giao đúng hạn…)">'+
    '<div class="kpi-cats" id="kpiCats">'+catPills+'</div>'+
    '<span class="kpi-count" id="kpiCount"></span>'+
    '<div class="kpi-items" id="kpiItems" data-selected="'+esc(key)+'">'+kpiListHtml(key)+'</div>'+
  '</div>';
  const businessCard=card(
    '<div class="kpi-hero">'+
      '<div class="kpi-badges"><span class="pill">'+esc(cat.label)+'</span><span class="kpi-scope-tag">'+esc(scope)+'</span>'+(guide.unit?'<span class="kpi-unit-tag">Đơn vị: '+esc(guide.unit)+'</span>':'')+'</div>'+
      '<h2>'+esc(name)+'</h2>'+
    '</div>'+
    '<div class="kpi-plain">'+
      '<h3>Chỉ số này đo gì?</h3><p>'+esc(guide.what)+'</p>'+
      '<h3>Cách tính dễ hiểu</h3><div class="kpi-formula">'+esc(guide.how)+'</div>'+
      '<h3>Tính theo mốc thời gian nào?</h3><p>'+esc(dateDesc)+'</p>'+
      (guide.note?'<h3>Ví dụ &amp; lưu ý quan trọng</h3><div class="kpi-note">'+esc(guide.note)+'</div>':'')+
      (boards.length?'<h3>Hiển thị trên dashboard</h3><div class="kpi-boards">'+boards.map(([bKey,[bTitle]])=>nav('catalog','board:'+bKey,bTitle,'kpi-board-chip')).join('')+'</div>':'')+
    '</div>'
  );
  const modelBlocks=models.map(m=>{
    const colExpr=catalog[m]?.columns[col];
    const mRulesCount=rules.filter(r=>r.models.includes(m)).length;
    return '<div style="margin:6px 0 10px"><div class="row"><strong>'+esc(title(m))+'</strong>'+
      source(m,'Mở SQL')+nav('catalog',m,'Xem trên sơ đồ','btn')+
      (mRulesCount?nav('quality',m,'Kiểm tra ('+mRulesCount+')','btn'):'')+'</div>'+
      (colExpr?'<code>'+esc(colExpr)+'</code>':'')+'</div>';
  }).join('');
  const techCard='<details class="box kpi-tech"><summary>Chi tiết kỹ thuật (SQL &amp; model nguồn)</summary>'+
    '<div class="kpi-tech-meta"><span><code>'+esc(ds+'.'+col)+'</code></span><span>Cột ngày: <code>'+esc(data.date)+'</code></span><span>'+source('retail','retail.py')+'</span></div>'+
    '<h3>Biểu thức SQL trên Superset</h3><code>'+esc(formula)+'</code>'+
    '<h3>Model Gold nguồn</h3>'+modelBlocks+
  '</details>';
  return intro+'<div class="kpi-layout">'+side+'<div class="kpi-main">'+businessCard+techCard+'</div></div>';
}
function mountKpi(){
  const itemsEl=$('kpiItems'),searchEl=$('kpiSearch'),catsEl=$('kpiCats');
  if(!itemsEl||!searchEl||!catsEl)return;
  const selected=itemsEl.dataset.selected;
  const refresh=()=>{
    itemsEl.innerHTML=kpiListHtml(selected);
    for(const b of catsEl.querySelectorAll('[data-kpi-cat]'))b.classList.toggle('on',b.dataset.kpiCat===kpiState.cat);
  };
  searchEl.oninput=()=>{kpiState.q=searchEl.value;refresh()};
  catsEl.onclick=e=>{
    const b=e.target.closest('[data-kpi-cat]');
    if(!b)return;
    kpiState.cat=b.dataset.kpiCat;
    refresh();
  };
  refresh();
  itemsEl.querySelector('.kpi-item.on')?.scrollIntoView({block:'nearest'});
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
const canvasLayers=[
  {id:'pg',label:'PostgreSQL',color:'#2563eb'},
  {id:'pg_extra',label:'PG ngoài pipeline',color:'#64748b'},
  {id:'stg',label:'Staging',color:'#d97706'},
  {id:'brz',label:'Bronze',color:'#c2410c'},
  {id:'slv',label:'Silver',color:'#4f46e5'},
  {id:'core',label:'Gold Dim/Fact',color:'#0d9488'},
  {id:'mart',label:'Gold Mart',color:'#059669'},
  {id:'ds',label:'BI Dataset',color:'#9333ea'},
  {id:'board',label:'Dashboard',color:'#7c3aed'}
];
const canvasLayerMap=Object.fromEntries(canvasLayers.map(l=>[l.id,l]));
const canvasPresets={
  lakehouse:{label:'Toàn bộ Lakehouse (OLTP → BI)',layers:['pg','stg','brz','slv','core','mart','board'],fk:false},
  dbt:{label:'Tầng dbt (Silver → Dim/Fact → Mart)',layers:['slv','core','mart'],fk:false},
  bi:{label:'Gold → Superset BI (Dataset & Dashboard)',layers:['core','mart','ds','board'],fk:false},
  erd:{label:'PostgreSQL ERD (28 bảng & FK)',layers:['pg','pg_extra'],fk:true}
};
const canvasState={
  preset:'lakehouse',
  layers:new Set(canvasPresets.lakehouse.layers),
  showFk:false,
  isolate:false,
  selected:null,
  wide:false,
  panelWidth:null,
  positions:{},
  tx:40,ty:68,scale:0.75,
  cleanup:null
};
function canvasLayerOf(id){
  if(id.startsWith('board:'))return 'board';
  if(id.startsWith('ds:'))return 'ds';
  const n=nodes[id];
  if(!n)return null;
  if(n.kind==='PostgreSQL')return nodes['bronze.'+n.name]?'pg':'pg_extra';
  if(n.kind==='Staging')return 'stg';
  if(n.kind==='Bronze')return 'brz';
  if(n.kind==='Silver')return 'slv';
  if(n.kind==='Gold')return n.name.startsWith('mart_')?'mart':'core';
  return null;
}
function canvasLabelOf(id){
  if(id.startsWith('board:'))return bi.dashboards[id.slice(6)][0];
  if(id.startsWith('ds:'))return id.slice(3);
  return nodes[id]?.name||id;
}
function canvasMetaOf(id){
  if(id.startsWith('board:')){
    const [,charts]=bi.dashboards[id.slice(6)];
    return {badge:'BI',sub:charts.length+' biểu đồ'};
  }
  if(id.startsWith('ds:')){
    const d=bi.datasets[id.slice(3)];
    return {badge:'DS',sub:Object.keys(d.metrics).length+' KPI · '+d.date};
  }
  const n=nodes[id],info=catalog[id],spec=nodes['bronze.'+n.name]?.spec;
  const colCount=info?Object.keys(info.columns).length:0;
  if(n.kind==='PostgreSQL'){
    const fkCount=Object.keys(info?.fk||{}).length;
    return {badge:spec?(spec.full?'FULL':'INC'):'OFF',sub:colCount+' cột'+(fkCount?' · '+fkCount+' FK':'')};
  }
  if(n.kind==='Staging'||n.kind==='Bronze'){
    return {badge:spec?.full?'FULL':'INC',sub:colCount+' cột · '+(spec?.cursor||'')};
  }
  if(n.kind==='Silver')return {badge:spec?.full?'REBUILD':'MERGE',sub:colCount+' cột'};
  if(n.kind==='Gold'){
    const prefix=n.name.split('_')[0];
    const badge=n.path.endsWith('.csv')?'SEED':({dim:'DIM',fact:'FACT',mart:'MART'}[prefix]||'GOLD');
    return {badge,sub:colCount?colCount+' cột':'Seed CSV'};
  }
  return {badge:n.kind,sub:''};
}
function buildCanvasModel(){
  const allNodes=[];
  const seen=new Set();
  const push=id=>{
    if(seen.has(id))return;
    const layer=canvasLayerOf(id);
    if(!layer)return;
    seen.add(id);
    allNodes.push({id,layer,label:canvasLabelOf(id),...canvasMetaOf(id)});
  };
  for(const k of keys)push(k);
  for(const k of ids){if(nodes[k].kind==='Gold')push(k)}
  for(const [ds] of datasets)push('ds:'+ds);
  for(const key of Object.keys(bi.dashboards))push('board:'+key);

  const flowEdges=[];
  const edgeSet=new Set();
  const addFlow=(from,to,kind)=>{
    if(!seen.has(from)||!seen.has(to)||from===to)return;
    const sig=from+'->'+to+'|'+kind;
    if(edgeSet.has(sig))return;
    edgeSet.add(sig);
    flowEdges.push({from,to,kind,fk:false});
  };
  for(const [consumer,input,kind] of edges){
    if(dataKinds.has(kind)&&seen.has(consumer)&&seen.has(input))addFlow(input,consumer,kind);
  }
  for(const [ds] of datasets){
    const dsId='ds:'+ds;
    for(const v of viewInputs(ds))addFlow(gold(v),dsId,'BI');
  }
  for(const [key,[,charts]] of Object.entries(bi.dashboards)){
    const boardId='board:'+key;
    for(const [,ds] of charts)addFlow('ds:'+ds,boardId,'Dashboard');
  }

  const fkEdges=[];
  for(const k of keys){
    if(nodes[k]?.kind!=='PostgreSQL')continue;
    for(const [col,[parent,pk]] of Object.entries(catalog[k]?.fk||{})){
      const target='postgres.'+parent;
      if(seen.has(target)&&target!==k)fkEdges.push({from:k,to:target,kind:col+' → '+pk,fk:true});
    }
  }
  return {allNodes,nodeMap:Object.fromEntries(allNodes.map(n=>[n.id,n])),flowEdges,fkEdges};
}
function activeCanvasGraph(model){
  const visible=new Set(model.allNodes.filter(n=>canvasState.layers.has(n.layer)).map(n=>n.id));
  const outAll=new Map();
  for(const e of model.flowEdges){
    (outAll.get(e.from)??outAll.set(e.from,[]).get(e.from)).push(e);
  }
  // Bridge across hidden intermediate layers so Mart -> Dashboard or PG -> Silver stays connected.
  const activeEdges=[];
  const edgeSeen=new Set();
  const pushEdge=(from,to,kind,fk=false)=>{
    if(from===to)return;
    const sig=from+'->'+to+(fk?'|fk':'');
    if(edgeSeen.has(sig))return;
    edgeSeen.add(sig);
    activeEdges.push({from,to,kind,fk});
  };
  for(const start of visible){
    const visited=new Set([start]);
    const queue=[...(outAll.get(start)||[])];
    while(queue.length){
      const e=queue.shift();
      if(visible.has(e.to)){
        pushEdge(start,e.to,e.kind,false);
      }else if(!visited.has(e.to)){
        visited.add(e.to);
        for(const next of outAll.get(e.to)||[])queue.push(next);
      }
    }
  }
  if(canvasState.showFk){
    for(const e of model.fkEdges){
      if(visible.has(e.from)&&visible.has(e.to))pushEdge(e.from,e.to,e.kind,true);
    }
  }
  let keep=visible;
  if(canvasState.isolate&&canvasState.selected&&visible.has(canvasState.selected)){
    const {up,down}=canvasLineage(canvasState.selected,activeEdges);
    keep=new Set([canvasState.selected,...up,...down]);
  }
  const nodesList=model.allNodes.filter(n=>keep.has(n.id));
  const edgesList=activeEdges.filter(e=>keep.has(e.from)&&keep.has(e.to));
  return {nodesList,edgesList};
}
function canvasLineage(root,edgesList){
  const out=new Map(),inc=new Map();
  for(const e of edgesList){
    (out.get(e.from)??out.set(e.from,[]).get(e.from)).push(e.to);
    (inc.get(e.to)??inc.set(e.to,[]).get(e.to)).push(e.from);
  }
  const bfs=(start,adj)=>{
    const seen=new Set([start]),q=[start];
    for(const cur of q)for(const nxt of adj.get(cur)||[])if(!seen.has(nxt)){seen.add(nxt);q.push(nxt)}
    seen.delete(start);
    return seen;
  };
  return {up:bfs(root,inc),down:bfs(root,out)};
}
function computeCanvasLayout(nodesList,edgesList,reset){
  const W=214,H=66,COL_GAP=115,ROW_GAP=16;
  if(canvasState.preset==='erd'&&canvasState.showFk){
    const domainRules=[
      [/categor|product|variant/,'Danh mục sản phẩm'],
      [/customer|cart|wishlist/,'Khách hàng & Giỏ hàng'],
      [/order|payment|coupon/,'Đơn hàng & Thanh toán'],
      [/delivery|shipment/,'Giao vận'],
      [/return|refund|review/,'Đổi trả & Đánh giá'],
      [/cit(y|ies)|store|inventory|inbound/,'Kho & Cửa hàng']
    ];
    const groupsMap=new Map();
    for(const n of nodesList){
      const d=domainRules.find(([re])=>re.test(n.label))?.[1]||'Khác';
      (groupsMap.get(d)??groupsMap.set(d,[]).get(d)).push(n);
    }
    const lanes=[];
    let col=0;
    for(const [label,items] of groupsMap){
      items.sort((a,b)=>a.label.localeCompare(b.label));
      const x=col*(W+95);
      lanes.push({x,label:label+' · '+items.length,color:'#2563eb'});
      items.forEach((n,i)=>{
        if(reset||!canvasState.positions[n.id])canvasState.positions[n.id]={x,y:i*(H+24)};
      });
      col++;
    }
    return {lanes,W,H};
  }
  const order=['pg','pg_extra','stg','brz','slv','core','mart','ds','board'];
  const byLayer=new Map();
  for(const n of nodesList)(byLayer.get(n.layer)??byLayer.set(n.layer,[]).get(n.layer)).push(n);
  const inc=new Map();
  for(const e of edgesList)if(!e.fk)(inc.get(e.to)??inc.set(e.to,[]).get(e.to)).push(e.from);

  const activeOrder=order.filter(l=>byLayer.has(l));
  const placed=new Map();
  const lanes=[];
  activeOrder.forEach((layerId,colIdx)=>{
    const items=byLayer.get(layerId);
    const x=colIdx*(W+COL_GAP);
    if(colIdx===0){
      items.sort((a,b)=>a.label.localeCompare(b.label));
    }else{
      items.sort((a,b)=>{
        const avg=id=>{
          const parents=(inc.get(id)||[]).filter(p=>placed.has(p));
          return parents.length?parents.reduce((s,p)=>s+placed.get(p),0)/parents.length:1e9;
        };
        return avg(a.id)-avg(b.id)||a.label.localeCompare(b.label);
      });
    }
    lanes.push({x,label:canvasLayerMap[layerId].label+' · '+items.length,color:canvasLayerMap[layerId].color});
    items.forEach((n,i)=>{
      const y=i*(H+ROW_GAP);
      placed.set(n.id,y);
      if(reset||!canvasState.positions[n.id])canvasState.positions[n.id]={x,y};
    });
  });
  return {lanes,W,H};
}
function canvasEdgePath(a,b,W,H){
  const dx=b.x-a.x;
  let x1,y1,x2,y2,c1x,c1y,c2x,c2y;
  if(Math.abs(dx)>=W*0.55){
    const forward=dx>=0;
    x1=forward?a.x+W:a.x;
    y1=a.y+H/2;
    x2=forward?b.x:b.x+W;
    y2=b.y+H/2;
    const bend=Math.max(44,Math.min(180,Math.abs(x2-x1)*0.48));
    c1x=forward?x1+bend:x1-bend;c1y=y1;
    c2x=forward?x2-bend:x2+bend;c2y=y2;
  }else{
    const down=b.y>=a.y;
    x1=a.x+W/2;y1=down?a.y+H:a.y;
    x2=b.x+W/2;y2=down?b.y:b.y+H;
    const bend=Math.max(36,Math.abs(y2-y1)*0.45);
    c1x=x1;c1y=down?y1+bend:y1-bend;
    c2x=x2;c2y=down?y2-bend:y2+bend;
  }
  return 'M'+x1+' '+y1+' C'+c1x+' '+c1y+' '+c2x+' '+c2y+' '+x2+' '+y2;
}
function canvasInspectorHtml(id,model,edgesList){
  const item=model.nodeMap[id];
  if(!item)return '';
  const layer=canvasLayerMap[item.layer];
  const upDirect=edgesList.filter(e=>e.to===id).map(e=>e.from);
  const downDirect=edgesList.filter(e=>e.from===id).map(e=>e.to);
  const uniq=arr=>[...new Set(arr)];
  const relChips=arr=>uniq(arr).map(k=>'<button class="cv-rel" data-cv-jump="'+esc(k)+'"><span class="dot" style="background:'+(canvasLayerMap[model.nodeMap[k]?.layer]?.color||'#64748b')+';width:7px;height:7px;border-radius:50%"></span>'+esc(canvasLabelOf(k))+'</button>').join('')||'<small>Không có trong chế độ lọc hiện tại</small>';

  let body='<div class="cv-panel-actions">';
  body+='<button class="btn '+(canvasState.isolate?'on':'')+'" data-cv-action="isolate">'+(canvasState.isolate?'Hiện toàn bộ':'Chỉ hiện nhánh này')+'</button>';
  if(nodes[id])body+=source(id,'Mở mã nguồn')+' ';
  if(catalog[id]){
    body+=nav('impact',id,'Ảnh hưởng','btn')+nav('quality',id,'Chất lượng','btn');
  }else if(id.startsWith('board:')||id.startsWith('ds:')){
    body+=source('retail','Mã Superset');
  }
  body+='</div>';

  let headMeta='<span class="cv-tag" style="color:'+layer.color+'">'+esc(layer.label)+' · '+esc(item.badge)+'</span>';

  if(id.startsWith('board:')){
    const [boardTitle,charts]=bi.dashboards[id.slice(6)];
    body+='<p><strong>Dashboard Superset</strong> · '+esc(boardTitle)+' ('+charts.length+' biểu đồ)</p>';
    body+='<h3>Đầu vào trực tiếp ('+uniq(upDirect).length+')</h3><div class="cv-rel-list">'+relChips(upDirect)+'</div>';
    body+='<h3>Biểu đồ ('+charts.length+')</h3><table class="cv-cols"><thead><tr><th>Biểu đồ</th><th>Dataset</th></tr></thead><tbody>'+
      charts.map(([t,d])=>'<tr><td>'+esc(t)+'</td><td><button class="cv-rel" data-cv-jump="ds:'+esc(d)+'">'+esc(d)+'</button></td></tr>').join('')+'</tbody></table>';
  }else if(id.startsWith('ds:')){
    const dsName=id.slice(3),d=bi.datasets[dsName];
    body+='<p><strong>Superset Dataset</strong> · Cột ngày: <code>'+esc(d.date)+'</code></p>';
    if(['inventory','store_inventory'].includes(dsName)){
      body+='<p><small>Khi đặt <code>SUPERSET_HISTORY_END</code>, Superset tính lại tồn kho tại ngày chốt từ <code>fact_inventory_daily</code> (+ <code>dim_store</code>, <code>dim_variant</code>, <code>dim_product</code>) thay vì đọc <code>mart_inventory_current</code>.</small></p>';
    }
    body+='<h3>Nguồn Gold ('+uniq(upDirect).length+')</h3><div class="cv-rel-list">'+relChips(upDirect)+'</div>';
    body+='<h3>Dashboard dùng ('+uniq(downDirect).length+')</h3><div class="cv-rel-list">'+relChips(downDirect)+'</div>';
    const ms=Object.entries(d.metrics);
    if(ms.length){
      body+='<h3>Chỉ số KPI ('+ms.length+')</h3><table class="cv-cols"><thead><tr><th>KPI</th><th>Công thức</th></tr></thead><tbody>'+
        ms.map(([c,[nm,f]])=>'<tr><td>'+nav('kpi',id.slice(3)+'.'+c,nm)+'</td><td><code>'+esc(f)+'</code></td></tr>').join('')+'</tbody></table>';
    }
  }else{
    const n=nodes[id],info=catalog[id],spec=nodes['bronze.'+n.name]?.spec,root=catalog['postgres.'+n.name];
    const domains=[
      [/inventory|inbound/,'Kho và nhập hàng'],[/return|refund/,'Đổi trả và hoàn tiền'],
      [/delivery|shipment|fulfilment/,'Giao vận'],[/review/,'Đánh giá'],[/coupon/,'Khuyến mãi'],
      [/customer|wishlist/,'Khách hàng'],[/order|payment|cart|sales|pos/,'Bán hàng'],
      [/categor|product|variant/,'Sản phẩm'],[/store|cit(y|ies)|staff/,'Mạng lưới bán lẻ']
    ];
    const domain=domains.find(([pattern])=>pattern.test(n.name))?.[1]||'Tham chiếu';
    headMeta+=' <small>· '+esc(domain)+' · '+esc(family(id))+'</small>';
    const mode=spec?(spec.full?'Nạp toàn bộ danh mục, ghi đè Bronze. Khóa vắng khỏi nguồn sẽ biến mất sau nạp.':
      'Trích tăng dần theo '+spec.cursor+' · Bronze upsert, Silver merge. Đọc lùi một kỳ, replay phần cũ hơn. Sync đối chiếu khóa, giữ dấu xóa đến purge.')+
      (spec.full?'':spec.cursor==='updated_at'?' Theo dõi cả cập nhật.':' Theo dõi dòng phát sinh theo thời điểm tạo.'):
      (n.kind==='PostgreSQL'?'Chưa chọn để nạp từ PostgreSQL.':
        n.path.endsWith('.csv')?'Seed CSV tham chiếu.':
        files[n.path]?.includes("materialized='incremental'")?'Merge tăng dần theo khóa.':'Dựng lại toàn bảng theo cấu hình Gold.');
    const grain=info?.pk||spec?.pk||({mart_inventory_current:'location_type, store_key, variant_key',mart_inventory_health_daily:'inventory_date, location_type, store_key, category_key'})[n.name];
    body+='<p><strong>'+(root?'Một dòng theo khóa nguồn ':'Một dòng theo khóa hoặc nhóm ')+'</strong><code>'+esc(grain||'chưa xác định')+'</code></p>';
    body+='<p>'+esc(mode)+'</p>';
    if(spec)body+='<p>'+source('bronze.'+n.name,'TableSpec')+' · '+source('postgres.'+n.name,'DDL gốc')+'</p>';
    const tasks=(incoming[id]||[]).filter(e=>e[2]==='Chọn').map(e=>source(e[0],e[0])).join(' · ');
    const load=spec?source(dag('init'))+' · '+source(dag(spec.full?'full_daily':'incremental_daily'))+' · '+
      source('tasks.oltp.staging_'+(spec.full?'full':'incremental'))+' · '+source(extract):'';
    const runs=[tasks,load].filter(Boolean).join(' · ');
    if(runs)body+='<p><strong>Điều phối:</strong> '+runs+'</p>';
    body+='<h3>Đầu vào trực tiếp ('+uniq(upDirect).length+')</h3><div class="cv-rel-list">'+relChips(upDirect)+'</div>';
    body+='<h3>Đầu ra trực tiếp ('+uniq(downDirect).length+')</h3><div class="cv-rel-list">'+relChips(downDirect)+'</div>';
    const mRules=rules.filter(r=>r.models.includes(id));
    if(mRules.length){
      body+='<h3>Kiểm tra chất lượng ('+mRules.length+')</h3><div class="cv-rel-list">'+
        mRules.map(r=>'<a class="cv-rel" href="#quality/'+encodeURIComponent(id)+'">'+esc(r.rule+(r.column?' · '+r.column:''))+'</a>').join('')+'</div>';
    }
    if(info&&Object.keys(info.columns).length){
      const colEntries=Object.entries(info.columns);
      body+='<h3>Cột và quan hệ ('+colEntries.length+')</h3>'+
        '<p><small>Staging và Bronze liệt kê cột nghiệp vụ theo cấu hình nguồn. Kiểu dữ liệu và FK tham chiếu DDL gốc.</small></p>'+
        '<input class="cv-col-filter" id="cvColFilter" type="search" placeholder="Lọc nhanh tên cột, ý nghĩa hoặc biểu thức…">'+
        '<table class="cv-cols" id="cvColTable"><thead><tr><th>Cột</th><th>Ý nghĩa / tham chiếu</th><th>Khai báo hoặc biểu thức</th></tr></thead><tbody>'+
        colEntries.map(([c,expr])=>{
          const note=columnNote(c);
          const fk=(root||info).fk?.[c];
          const fkBtn=fk?' → <button class="cv-rel" data-cv-jump="postgres.'+esc(fk[0])+'">'+esc(fk.join('.'))+'</button>':'';
          const excluded=spec&&n.kind==='PostgreSQL'&&!spec.columns.includes(c)?'<br><span class="cv-excluded">Loại khi nạp</span>':'';
          const searchStr=(c+' '+note+' '+expr+(fk?' '+fk.join('.'):'')).toLowerCase();
          return '<tr data-search="'+esc(searchStr)+'"><td>'+esc(c)+'</td><td>'+esc(note)+fkBtn+'</td><td><code>'+esc(expr)+'</code>'+excluded+'</td></tr>';
        }).join('')+'</tbody></table>';
    }
  }
  const headBtns='<div class="cv-panel-head-btns">'+
    '<button class="cv-panel-close" data-cv-action="wide" title="Mở rộng / Thu gọn bảng chi tiết">'+(canvasState.wide?'⤡':'⤢')+'</button>'+
    '<button class="cv-panel-close" data-cv-action="close" title="Đóng">✕</button></div>';
  return '<div class="cv-panel-head"><div>'+headMeta+'<h2>'+esc(item.label)+'</h2></div>'+headBtns+'</div><div class="cv-panel-body">'+body+'</div>';
}
function canvasPage(page,key){
  return '<div class="cv-head"><div class="cv-head-left"><span class="label">Dữ liệu</span><h1>Danh mục bảng</h1><small class="mute" id="cvStats"></small></div></div>'+
    '<div class="cv-bar">'+
      '<select id="cvPreset" aria-label="Chế độ xem">'+Object.entries(canvasPresets).map(([k,p])=>'<option value="'+k+'" '+(canvasState.preset===k?'selected':'')+'>'+esc(p.label)+'</option>').join('')+'</select>'+
      '<div class="cv-search-wrap"><input id="cvSearch" type="search" placeholder="Tìm bảng / model / BI…" autocomplete="off"><div class="cv-search-menu" id="cvSearchMenu" hidden></div></div>'+
      '<div class="cv-chips" id="cvChips"></div>'+
      '<button class="cv-chip '+(canvasState.showFk?'on':'')+'" id="cvFkToggle"><span class="dot" style="background:#64748b"></span>FK nguồn</button>'+
    '</div>'+
    '<div class="cv-workspace">'+
      '<div class="cv-stage" id="cvStage">'+
        '<div class="cv-world" id="cvWorld"><svg class="cv-svg" id="cvSvg"></svg><div id="cvLanes"></div><div id="cvNodes"></div></div>'+
        '<div class="cv-controls">'+
          '<button id="cvZoomOut" title="Thu nhỏ (-)">−</button>'+
          '<span class="cv-zoom-val" id="cvZoomVal">100%</span>'+
          '<button id="cvZoomIn" title="Phóng to (+)">+</button>'+
          '<button id="cvFit" title="Vừa màn hình (0)">Vừa khung</button>'+
          '<button id="cvReset" title="Sắp xếp lại vị trí">Sắp xếp lại</button>'+
        '</div>'+
        '<div class="cv-hint">Kéo nền để di chuyển · Lăn chuột để thu phóng · Kéo thẻ để sắp xếp · Bấm thẻ xem chi tiết</div>'+
      '</div>'+
      '<div class="cv-resize" id="cvResize" hidden title="Kéo để chỉnh độ rộng bảng chi tiết"></div>'+
      '<div class="cv-panel" id="cvPanel" hidden></div>'+
    '</div>';
}
function mountCanvas(focusKey){
  if(canvasState.cleanup){canvasState.cleanup();canvasState.cleanup=null}
  const model=buildCanvasModel();
  if(focusKey&&model.nodeMap[focusKey]){
    const layer=canvasLayerOf(focusKey);
    if(layer)canvasState.layers.add(layer);
    canvasState.selected=focusKey;
  }
  const stage=$('cvStage'),world=$('cvWorld'),svgEl=$('cvSvg'),lanesEl=$('cvLanes'),nodesEl=$('cvNodes'),panel=$('cvPanel'),resizeEl=$('cvResize');
  const zoomVal=$('cvZoomVal'),chipsEl=$('cvChips'),statsEl=$('cvStats'),searchEl=$('cvSearch'),searchMenu=$('cvSearchMenu');
  let curGraph={nodesList:[],edgesList:[]},layoutInfo={lanes:[],W:214,H:66};
  let edgePaths=[];
  let spaceDown=false;

  const syncPanelWidth=()=>{
    panel.classList.toggle('wide',canvasState.wide);
    panel.style.width=!canvasState.wide&&canvasState.panelWidth?canvasState.panelWidth+'px':'';
  };
  const syncHash=id=>{
    const next=id?'#catalog/'+encodeURIComponent(id):'#catalog';
    if(location.hash!==next)history.replaceState(null,'',next);
  };
  const applyTransform=()=>{
    world.style.transform='translate('+canvasState.tx+'px,'+canvasState.ty+'px) scale('+canvasState.scale+')';
    const gap=Math.max(10,22*canvasState.scale);
    stage.style.backgroundSize=gap+'px '+gap+'px';
    stage.style.backgroundPosition=(canvasState.tx%gap)+'px '+(canvasState.ty%gap)+'px';
    zoomVal.textContent=Math.round(canvasState.scale*100)+'%';
  };
  const fitView=(targetIds)=>{
    const list=(targetIds||curGraph.nodesList.map(n=>n.id)).filter(id=>canvasState.positions[id]);
    if(!list.length)return;
    let minX=Infinity,minY=Infinity,maxX=-Infinity,maxY=-Infinity;
    for(const id of list){
      const p=canvasState.positions[id];
      minX=Math.min(minX,p.x);minY=Math.min(minY,p.y-46);
      maxX=Math.max(maxX,p.x+layoutInfo.W);maxY=Math.max(maxY,p.y+layoutInfo.H);
    }
    const r=stage.getBoundingClientRect();
    const pad=48,bw=Math.max(1,maxX-minX),bh=Math.max(1,maxY-minY);
    canvasState.scale=Math.max(0.18,Math.min(1.15,Math.min((r.width-pad*2)/bw,(r.height-pad*2)/bh)));
    canvasState.tx=(r.width-bw*canvasState.scale)/2-minX*canvasState.scale;
    canvasState.ty=(r.height-bh*canvasState.scale)/2-minY*canvasState.scale;
    applyTransform();
  };
  const centerOn=(id,minScale=0.85)=>{
    const p=canvasState.positions[id];
    if(!p)return;
    const r=stage.getBoundingClientRect();
    canvasState.scale=Math.max(canvasState.scale,minScale);
    canvasState.tx=r.width/2-(p.x+layoutInfo.W/2)*canvasState.scale;
    canvasState.ty=r.height/2-(p.y+layoutInfo.H/2)*canvasState.scale;
    applyTransform();
  };
  const zoomAt=(factor,cx,cy)=>{
    const next=Math.max(0.15,Math.min(2.5,canvasState.scale*factor));
    const ratio=next/canvasState.scale;
    canvasState.tx=cx-(cx-canvasState.tx)*ratio;
    canvasState.ty=cy-(cy-canvasState.ty)*ratio;
    canvasState.scale=next;
    applyTransform();
  };
  const updateSelectionStyles=()=>{
    const sel=canvasState.selected;
    const lin=sel?canvasLineage(sel,curGraph.edgesList):{up:new Set(),down:new Set()};
    for(const el of nodesEl.children){
      const id=el.dataset.id;
      el.classList.toggle('sel',id===sel);
      el.classList.toggle('up',Boolean(sel&&lin.up.has(id)));
      el.classList.toggle('down',Boolean(sel&&lin.down.has(id)));
      el.classList.toggle('dim',Boolean(sel&&id!==sel&&!lin.up.has(id)&&!lin.down.has(id)));
    }
    for(const item of edgePaths){
      const e=item.edge;
      const isUp=Boolean(sel&&(e.to===sel||lin.up.has(e.to))&&lin.up.has(e.from));
      const isDown=Boolean(sel&&(e.from===sel||lin.down.has(e.from))&&lin.down.has(e.to));
      item.el.classList.toggle('up',isUp);
      item.el.classList.toggle('down',isDown);
      item.el.classList.toggle('dim',Boolean(sel&&!isUp&&!isDown));
      item.el.setAttribute('marker-end',isUp?'url(#cvArrUp)':isDown?'url(#cvArrDown)':'url(#cvArr)');
    }
    if(sel&&model.nodeMap[sel]){
      panel.hidden=false;
      resizeEl.hidden=false;
      syncPanelWidth();
      panel.innerHTML=canvasInspectorHtml(sel,model,curGraph.edgesList);
      const colFilter=$('cvColFilter');
      if(colFilter){
        colFilter.oninput=()=>{
          const q=colFilter.value.trim().toLowerCase();
          for(const tr of $('cvColTable').querySelectorAll('tbody tr'))tr.hidden=Boolean(q&&!tr.dataset.search.includes(q));
        };
      }
    }else{
      panel.hidden=true;
      resizeEl.hidden=true;
      panel.innerHTML='';
    }
  };
  const updateEdgesFor=(movedId)=>{
    for(const item of edgePaths){
      if(!movedId||item.edge.from===movedId||item.edge.to===movedId){
        const a=canvasState.positions[item.edge.from],b=canvasState.positions[item.edge.to];
        if(a&&b)item.el.setAttribute('d',canvasEdgePath(a,b,layoutInfo.W,layoutInfo.H));
      }
    }
  };
  const renderChips=()=>{
    chipsEl.innerHTML=canvasLayers.map(l=>
      '<button class="cv-chip '+(canvasState.layers.has(l.id)?'on':'')+'" data-layer="'+l.id+'"><span class="dot" style="background:'+l.color+'"></span>'+esc(l.label)+'</button>'
    ).join('');
    $('cvFkToggle').classList.toggle('on',canvasState.showFk);
  };
  const rebuild=(resetLayout=false,shouldFit=false)=>{
    curGraph=activeCanvasGraph(model);
    layoutInfo=computeCanvasLayout(curGraph.nodesList,curGraph.edgesList,resetLayout);
    statsEl.textContent=curGraph.nodesList.length+' nút · '+curGraph.edgesList.length+' liên kết';
    lanesEl.innerHTML=layoutInfo.lanes.map(l=>
      '<div class="cv-lane" style="left:'+l.x+'px;border-color:'+l.color+'55;color:'+l.color+'">'+esc(l.label)+'</div>'
    ).join('');
    svgEl.innerHTML='<defs>'+
      '<marker id="cvArr" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#94a3b8"/></marker>'+
      '<marker id="cvArrUp" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#2563eb"/></marker>'+
      '<marker id="cvArrDown" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#0d9488"/></marker>'+
      '</defs>';
    edgePaths=[];
    const frag=document.createDocumentFragment();
    for(const e of curGraph.edgesList){
      const a=canvasState.positions[e.from],b=canvasState.positions[e.to];
      if(!a||!b)continue;
      const p=document.createElementNS('http://www.w3.org/2000/svg','path');
      p.setAttribute('class','cv-edge'+(e.fk?' fk':''));
      p.setAttribute('d',canvasEdgePath(a,b,layoutInfo.W,layoutInfo.H));
      p.setAttribute('marker-end','url(#cvArr)');
      frag.appendChild(p);
      edgePaths.push({edge:e,el:p});
    }
    svgEl.appendChild(frag);
    nodesEl.innerHTML=curGraph.nodesList.map(n=>{
      const p=canvasState.positions[n.id],layer=canvasLayerMap[n.layer];
      return '<div class="cv-node" data-id="'+esc(n.id)+'" style="left:'+p.x+'px;top:'+p.y+'px;--c:'+layer.color+'">'+
        '<div class="cv-node-top"><span class="cv-tag">'+esc(layer.label)+'</span><span class="cv-badge">'+esc(n.badge)+'</span></div>'+
        '<div class="cv-name" title="'+esc(n.label)+'">'+esc(n.label)+'</div>'+
        '<div class="cv-sub">'+esc(n.sub)+'</div></div>';
    }).join('');
    renderChips();
    updateSelectionStyles();
    if(shouldFit)fitView();
    else applyTransform();
  };

  let resizing=null;
  resizeEl.onpointerdown=e=>{
    e.stopPropagation();
    e.preventDefault();
    resizing={sx:e.clientX,sw:panel.getBoundingClientRect().width};
    resizeEl.classList.add('active');
    resizeEl.setPointerCapture(e.pointerId);
  };
  resizeEl.onpointermove=e=>{
    if(!resizing)return;
    const maxW=Math.round(stage.parentElement.getBoundingClientRect().width*0.82);
    const next=Math.max(300,Math.min(maxW,Math.round(resizing.sw+(resizing.sx-e.clientX))));
    canvasState.wide=false;
    canvasState.panelWidth=next;
    syncPanelWidth();
    const wideBtn=panel.querySelector('[data-cv-action="wide"]');
    if(wideBtn)wideBtn.textContent='⤢';
  };
  const endResize=()=>{
    if(!resizing)return;
    resizing=null;
    resizeEl.classList.remove('active');
  };
  resizeEl.onpointerup=endResize;
  resizeEl.onpointercancel=endResize;

  let interaction=null;
  stage.onpointerdown=e=>{
    if(e.target.closest('.cv-controls'))return;
    const cardEl=e.target.closest('.cv-node');
    if(cardEl&&!spaceDown&&e.button===0){
      const id=cardEl.dataset.id,p=canvasState.positions[id];
      interaction={type:'drag',id,el:cardEl,sx:e.clientX,sy:e.clientY,ox:p.x,oy:p.y,moved:false};
      cardEl.setPointerCapture(e.pointerId);
    }else if(e.button===0||e.button===1){
      interaction={type:'pan',sx:e.clientX,sy:e.clientY,otx:canvasState.tx,oty:canvasState.ty,moved:false};
      stage.classList.add('panning');
      stage.setPointerCapture(e.pointerId);
    }
  };
  stage.onpointermove=e=>{
    if(!interaction)return;
    const dx=e.clientX-interaction.sx,dy=e.clientY-interaction.sy;
    if(Math.hypot(dx,dy)>4)interaction.moved=true;
    if(interaction.type==='pan'){
      canvasState.tx=interaction.otx+dx;
      canvasState.ty=interaction.oty+dy;
      applyTransform();
    }else if(interaction.type==='drag'&&interaction.moved){
      interaction.el.classList.add('dragging');
      const nx=Math.round(interaction.ox+dx/canvasState.scale);
      const ny=Math.round(interaction.oy+dy/canvasState.scale);
      canvasState.positions[interaction.id]={x:nx,y:ny};
      interaction.el.style.left=nx+'px';
      interaction.el.style.top=ny+'px';
      updateEdgesFor(interaction.id);
    }
  };
  const endPointer=e=>{
    if(!interaction)return;
    const act=interaction;
    interaction=null;
    stage.classList.remove('panning');
    if(act.type==='drag'){
      act.el.classList.remove('dragging');
      if(!act.moved){
        canvasState.selected=act.id;
        syncHash(act.id);
        updateSelectionStyles();
      }
    }else if(act.type==='pan'&&!act.moved){
      if(canvasState.selected&&!canvasState.isolate){
        canvasState.selected=null;
        syncHash(null);
        updateSelectionStyles();
      }
    }
  };
  stage.onpointerup=endPointer;
  stage.onpointercancel=endPointer;
  stage.ondblclick=e=>{
    const cardEl=e.target.closest('.cv-node');
    if(cardEl)centerOn(cardEl.dataset.id,1.0);
  };
  stage.addEventListener('wheel',e=>{
    e.preventDefault();
    const r=stage.getBoundingClientRect();
    const factor=e.deltaY<0?1.12:1/1.12;
    zoomAt(factor,e.clientX-r.left,e.clientY-r.top);
  },{passive:false});

  $('cvPreset').onchange=e=>{
    const p=canvasPresets[e.target.value];
    if(!p)return;
    canvasState.preset=e.target.value;
    canvasState.layers=new Set(p.layers);
    canvasState.showFk=p.fk;
    canvasState.isolate=false;
    canvasState.positions={};
    rebuild(true,true);
  };
  chipsEl.onclick=e=>{
    const btnEl=e.target.closest('[data-layer]');
    if(!btnEl)return;
    const l=btnEl.dataset.layer;
    if(canvasState.layers.has(l)){
      if(canvasState.layers.size>1)canvasState.layers.delete(l);
    }else canvasState.layers.add(l);
    rebuild(true,true);
  };
  $('cvFkToggle').onclick=()=>{canvasState.showFk=!canvasState.showFk;rebuild(false,false)};
  $('cvZoomIn').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1.22,r.width/2,r.height/2)};
  $('cvZoomOut').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1/1.22,r.width/2,r.height/2)};
  $('cvFit').onclick=()=>fitView();
  $('cvReset').onclick=()=>{canvasState.positions={};rebuild(true,true)};

  const jumpTo=id=>{
    const item=model.nodeMap[id];
    if(!item)return;
    const needRebuild=!canvasState.layers.has(item.layer)||canvasState.isolate;
    if(!canvasState.layers.has(item.layer))canvasState.layers.add(item.layer);
    canvasState.selected=id;
    syncHash(id);
    if(needRebuild)rebuild(true,false);
    else updateSelectionStyles();
    centerOn(id,0.95);
    searchMenu.hidden=true;
    searchEl.value='';
  };
  panel.onclick=e=>{
    const act=e.target.closest('[data-cv-action]')?.dataset.cvAction;
    if(act==='wide'){
      canvasState.wide=!canvasState.wide;
      syncPanelWidth();
      const wideBtn=panel.querySelector('[data-cv-action="wide"]');
      if(wideBtn)wideBtn.textContent=canvasState.wide?'⤡':'⤢';
      return;
    }
    if(act==='close'){
      canvasState.selected=null;
      syncHash(null);
      if(canvasState.isolate){canvasState.isolate=false;rebuild(true,true)}
      else updateSelectionStyles();
      return;
    }
    if(act==='isolate'){
      canvasState.isolate=!canvasState.isolate;
      rebuild(true,true);
      return;
    }
    const target=e.target.closest('[data-cv-jump]')?.dataset.cvJump;
    if(target)jumpTo(target);
  };
  searchEl.oninput=()=>{
    const q=searchEl.value.trim().toLowerCase();
    if(!q){searchMenu.hidden=true;return}
    const hits=model.allNodes.filter(n=>n.label.toLowerCase().includes(q)||n.id.toLowerCase().includes(q)).slice(0,18);
    searchMenu.innerHTML=hits.map(n=>'<button data-hit="'+esc(n.id)+'"><span>'+esc(n.label)+'</span><small style="color:'+canvasLayerMap[n.layer].color+'">'+esc(canvasLayerMap[n.layer].label)+'</small></button>').join('')||'<small style="padding:6px;display:block">Không thấy bảng phù hợp</small>';
    searchMenu.hidden=false;
  };
  searchEl.onkeydown=e=>{
    if(e.key==='Enter'){searchMenu.querySelector('[data-hit]')?.click()}
    if(e.key==='Escape'){searchMenu.hidden=true;searchEl.blur()}
  };
  searchMenu.onclick=e=>{const id=e.target.closest('[data-hit]')?.dataset.hit;if(id)jumpTo(id)};

  const onKeyDown=e=>{
    if($('study').hidden||e.target.tagName==='INPUT'||e.target.tagName==='SELECT')return;
    if(e.code==='Space'){spaceDown=true;stage.style.cursor='grab'}
    else if(e.key==='='||e.key==='+'){const r=stage.getBoundingClientRect();zoomAt(1.2,r.width/2,r.height/2)}
    else if(e.key==='-'){const r=stage.getBoundingClientRect();zoomAt(1/1.2,r.width/2,r.height/2)}
    else if(e.key==='0'){fitView()}
    else if(e.key==='Escape'){
      if(canvasState.isolate){canvasState.isolate=false;rebuild(true,true)}
      else if(canvasState.selected){canvasState.selected=null;syncHash(null);updateSelectionStyles()}
    }
  };
  const onKeyUp=e=>{if(e.code==='Space'){spaceDown=false;stage.style.cursor=''}};
  const onDocClick=e=>{if(!e.target.closest('.cv-search-wrap'))searchMenu.hidden=true};
  window.addEventListener('keydown',onKeyDown);
  window.addEventListener('keyup',onKeyUp);
  document.addEventListener('click',onDocClick);
  canvasState.cleanup=()=>{
    window.removeEventListener('keydown',onKeyDown);
    window.removeEventListener('keyup',onKeyUp);
    document.removeEventListener('click',onDocClick);
  };

  rebuild(Object.keys(canvasState.positions).length===0,!(focusKey&&model.nodeMap[focusKey]));
  if(focusKey&&model.nodeMap[focusKey])centerOn(focusKey,0.92);
}
function showPage(){
  if(canvasState.cleanup){canvasState.cleanup();canvasState.cleanup=null}
  let [page,value='']=location.hash.slice(1).split('/');
  let key='';
  try{key=decodeURIComponent(value)}catch{key=''}
  if(page==='canvas'||page==='lineage')page='catalog';
  if(!Object.hasOwn(pages,page))page='architecture';
  if(page==='code'){
    location.replace('#'+encodeURIComponent(JSON.stringify([flow,current||'tasks.oltp.staging_full',0])));
    return;
  }
  $('menu').innerHTML=Object.entries(pages).map(([id,label])=>
    (groups[id]?'<small>'+groups[id]+'</small>':'')+nav(id,'',label,id===page?'active':'')).join('');
  const views={architecture:studyPage,business:studyPage,recovery:drill,impact:inspect,
    catalog:canvasPage,quality:()=>quality(key),kpi,health};
  $('study').classList.toggle('canvas-mode',page==='catalog');
  $('study').innerHTML=(page==='catalog'?'':'<span class="label">'+esc(groups[page]||'D&K · Code Atlas')+'</span><h1>'+pages[page]+'</h1>')+
    (outdated.length?paragraph('Cấu hình BI đã thay đổi. Chạy export_bi.py rồi dựng lại Atlas trước khi dùng quan hệ Superset.'):'')+views[page](page,key);
  if(page==='catalog')mountCanvas(key);
  if(page==='kpi')mountKpi();
  window.scrollTo(0,0);
}
$('study').onchange=e=>{
  const input=e.target;
  if(input.dataset.page)location.hash=input.dataset.page+'/'+encodeURIComponent(input.value);
  if(input.id==='historyMode'){historical=input.checked;showPage()}
};
$('home').onclick=()=>{location.hash='architecture'};
