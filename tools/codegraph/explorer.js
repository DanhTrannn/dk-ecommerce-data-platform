const {catalog,bi,tests,terms,stale,outdated}=graph.atlas;
const pages={
  architecture:'Kiến trúc hệ thống',technology:'Công nghệ ứng dụng',business:'Luồng nghiệp vụ',
  catalog:'Danh mục bảng',kpi:'Từ điển KPI',
  quality:'Chất lượng dữ liệu',impact:'Phạm vi ảnh hưởng',recovery:'Sự cố và phục hồi',
  health:'Sức khỏe Atlas',code:'Bản đồ mã nguồn',notebook:'Notebook EDA'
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
const technologies=graph.atlas.technologies;
let techQuery='';
function technologyPage(page,key){
  if(!Object.hasOwn(technologies,key))key='pyarrow';
  const tech=technologies[key];
  const groups=[...new Set(Object.values(technologies).map(t=>t.group))];
  const menu=groups.map(group=>'<section><div class="label">'+esc(group)+'</div>'+
    Object.entries(technologies).filter(([,t])=>t.group===group).map(([id,t])=>
      '<a class="kpi-item'+(id===key?' on':'')+'" href="#technology/'+id+'" data-tech="'+id+'"'+
      (id===key?' aria-current="page"':'')+'><strong>'+esc(t.name)+'</strong><small>'+esc(t.purpose)+'</small></a>').join('')+'</section>').join('');
  const examples=tech.uses.map(([topic,lesson,id,line,notes],i)=>{
    const path=nodes[id].path;
    const annotated=notes.map(([number,note])=>{
      const label=path.split('/').pop()+' · L'+number+' ↗';
      const jump=number===line?source(id,label,number):btn(id,esc(label),'tech-line',number);
      return '<div class="tech-note'+(number===line?' focus':'')+'">'+jump+
        codeSnippet(src[path][number-1].trim(),codeLang(path).id)+paragraph(note)+'</div>';
    }).join('');
    return '<details class="tech-example"'+(i===0?' open':'')+'><summary>'+esc(topic)+'</summary>'+
      paragraph(lesson)+annotated+'</details>';
  }).join('');
  const simulation=tech.simulation;
  const grid=(headers,rows)=>table(headers,rows.map(row=>row.map(esc)));
  const calculator=key==='pyarrow'?'<div class="tech-calc"><label>Thử với số dòng khác'+
    '<input id="techRows" type="number" min="0" max="1000000000" step="1" value="450000"></label>'+
    '<small>Giả định một lượt trích xuất, đọc 10.000 dòng mỗi lô và gom 200.000 dòng mỗi lần ghi.</small>'+
    '<output id="techTotals" for="techRows"></output></div>':'';
  const [problem,action,outcome]=tech.story;
  const illustration=tech.illustration?'<div class="tech-illustration">'+grid(tech.illustration[0],tech.illustration.slice(1))+
    '<small>“Chưa có” biểu thị ô trống trong dữ liệu.</small></div>':'';
  const chapters=[
    ['Tình huống','<h3>'+esc(tech.why)+'</h3>'+paragraph(problem)+paragraph(action)+
      '<div class="kpi-formula">'+esc(outcome)+'</div>'+illustration+
      '<div class="kpi-boards"><span>Liên quan</span>'+tech.related.map(id=>nav(page,id,technologies[id].name,'kpi-board-chip')).join('')+'</div>'],
    ['Hỏi đáp',tech.concepts.map(([question,answer,term,text])=>
      '<h3>'+esc(question)+'</h3>'+paragraph(answer)+'<details class="tech-term"><summary>Thuật ngữ · '+
      esc(term)+'</summary>'+paragraph(text)+'</details>').join('')],
    ['Nguyên lý','<h3>Cơ chế có sẵn của '+esc(tech.name)+'</h3>'+paragraph(tech.managed)+paragraph(tech.mechanism)],
    ['Luồng xử lý','<ol class="tech-flow">'+tech.flow.map(step=>'<li>'+esc(step)+'</li>').join('')+'</ol>'],
    ['Đọc code','<div class="tech-examples"><span class="label">Đồ án trực tiếp triển khai · '+tech.uses.length+
      ' ví dụ</span>'+paragraph('Chọn kỹ thuật để xem các dòng quan trọng. Bấm tên tệp để mở mã trong ngữ cảnh.')+examples+'</div>'],
    ['Mô phỏng','<h3>'+esc(simulation.title)+'</h3><small>Ví dụ minh họa · Không phải số liệu thực thi</small>'+
      grid(['Bước','Dữ liệu và điều kiện','Kết quả'],simulation.rows)+paragraph(simulation.result)+calculator],
    ['Thiết kế',grid(['Phương án','Lợi ích','Đánh đổi'],tech.choices)],
    ['Mở rộng','<h3>Giới hạn cần lưu ý</h3>'+paragraph(tech.limit)+'<h3>Hướng học thêm</h3>'+paragraph(tech.extension)]
  ];
  const toc=chapters.map(([label],i)=>'<button type="button" data-chapter="'+i+'" aria-controls="techPart'+i+'">'+
    '<b>0'+(i+1)+'</b> '+label+'</button>').join('');
  const parts=chapters.map(([label,body],i)=>'<details class="box tech-part" id="techPart'+i+'"'+(i<2?' open':'')+'>'+
    '<summary>0'+(i+1)+' · '+label+'</summary>'+body+'<button class="tech-top">↑ Mục lục</button></details>').join('');
  return '<div class="kpi-layout tech-layout"><nav class="kpi-side" aria-label="Danh sách công nghệ">'+
    '<input type="search" class="kpi-search" id="techSearch" aria-label="Tìm công nghệ hoặc công việc" placeholder="Tìm theo tên hoặc việc cần làm…" value="'+esc(techQuery)+'">'+
    '<div id="techList" class="kpi-items">'+menu+'</div><small id="techCount" class="kpi-count" aria-live="polite"></small></nav>'+
    '<div class="kpi-main"><div class="box tech-intro"><span class="label">'+esc(tech.group)+'</span>'+
    '<h2>'+esc(tech.name)+'</h2>'+paragraph(tech.role)+'<nav id="techToc" aria-label="Mục lục bài học">'+toc+'</nav></div>'+parts+'</div></div>';
}
function mountTechnology(){
  const search=$('techSearch'),list=$('techList');
  const main=document.querySelector('.tech-layout .kpi-main');
  const annotations=[...main.querySelectorAll('.tech-note')];
  main.onclick=e=>{
    const link=e.target.closest('button[data-key]');
    if(link)history.replaceState({techNote:annotations.indexOf(link.closest('.tech-note'))},'');
    const jump=e.target.closest('[data-chapter]');
    if(jump){
      const part=$(jump.getAttribute('aria-controls'));
      part.open=true;
      part.querySelector('summary').focus({preventScroll:true});
      part.scrollIntoView();
    }
    if(e.target.matches('.tech-top')){
      $('techToc').querySelector('button').focus({preventScroll:true});
      main.scrollIntoView();
    }
  };
  const rows=$('techRows');
  if(rows){
    rows.oninput=()=>{
      const n=rows.valueAsNumber;
      $('techTotals').textContent=rows.validity.valid&&Number.isInteger(n)?
        Math.ceil(n/10000)+' lô có dữ liệu · '+(Math.floor(n/10000)+1)+' lần fetchmany · '+
        Math.ceil(n/200000)+' lần append · '+(n%200000).toLocaleString('vi-VN')+' dòng ghi ở nhánh xử lý phần dư':
        'Nhập số nguyên từ 0 đến 1.000.000.000.';
    };
    rows.oninput();
  }
  const normalize=text=>text.toLowerCase().normalize('NFD').replace(/\p{M}/gu,'').replaceAll('đ','d');
  const filter=()=>{
    techQuery=search.value;
    const q=normalize(techQuery.trim());
    let count=0;
    for(const link of list.querySelectorAll('a')){
      const t=technologies[link.dataset.tech];
      const examples=t.uses.map(([topic,lesson,id,,notes])=>[topic,lesson,
        ...notes.map(([line,note])=>note+' '+src[nodes[id].path][line-1])].join(' '));
      const content=[t.name,t.group,t.purpose,t.role,t.why,t.story,t.managed,t.mechanism,t.limit,t.extension,t.concepts,t.flow,
        t.simulation.title,t.simulation.rows,t.simulation.result,t.choices,...examples];
      link.hidden=!normalize(content.flat(2).join(' ')).includes(q);
      if(!link.hidden)count++;
    }
    for(const group of list.children)group.hidden=!group.querySelector('a:not([hidden])');
    $('techCount').textContent=count?count+' công nghệ':'Không tìm thấy. Thử tên công cụ hoặc kỹ thuật khác.';
  };
  search.oninput=filter;
  search.onkeydown=e=>{
    if(e.key==='Enter')list.querySelector('a:not([hidden])')?.click();
  };
  filter();
  const active=list.querySelector('.on');
  if(active.hidden){search.value='';filter()}
  active.scrollIntoView({block:'nearest'});
  const reveal=target=>{
    if(!target)return;
    target.closest('.tech-part').open=true;
    const example=target.closest('.tech-example,.tech-term');
    if(example)example.open=true;
    target.scrollIntoView({block:'center'});
  };
  const findTopic=()=>{
    const q=normalize(search.value.trim());
    if(!q||normalize(active.textContent).includes(q)||normalize(main.querySelector('.tech-intro p').textContent).includes(q))return;
    const match=selector=>[...main.querySelectorAll(selector)].find(el=>normalize(el.textContent).includes(q));
    reveal(match('.tech-example summary')||match('.tech-part :is(h3,p,code,li,td,.kpi-formula,.tech-term summary)'));
  };
  active.onclick=findTopic;
  if(annotations[history.state?.techNote])reveal(annotations[history.state.techNote]);
  else findTopic();
}
function studyPage(page,key){
  const group=page==='architecture'?architecture:businesses;
  if(!Object.hasOwn(group,key))key=Object.keys(group)[0];
  const introduction=page==='architecture'?'Bắt đầu với một đơn hàng. Chọn từng tệp để xem mã, rồi dùng nút quay lại của trình duyệt để tiếp tục.':'Chọn một kịch bản để theo dấu điều kiện, thay đổi dữ liệu và điểm cần đối chiếu.';
  return paragraph(introduction)+tabs(page,Object.keys(group),key)+numbered(group[key].map(([name,text,id])=>
    '<h3>'+esc(name)+'</h3>'+paragraph(text)+source(id,nodes[id].route||nodes[id].path+' · '+title(id))+
    ' · '+nav('impact',id,'Ảnh hưởng')+(catalog[id]?' · '+nav('catalog',id,'Danh mục bảng'):'')));
}
const recoveryLevels={
  auto:'Tự xử lý có điều kiện',retry:'Thử lại có giới hạn',manual:'Cần người xử lý',gap:'Chưa tự phục hồi trọn vẹn'
};
const recoveryFilter={text:'',level:''};
function publicationDemo(){
  const phases=[
    ['Trước khi thay','A','A','A','Các view đang đọc kỳ A dù bảng mới có thể đã tính xong.'],
    ['Dừng giữa chừng','A','B','A','View doanh thu đòi mã B nhưng mã chung vẫn là A. Điều kiện lọc loại mọi dòng. View sản phẩm cũ vẫn có thể đọc A.'],
    ['Đã thay các view','A','B','B','Cả hai view chờ mã B. Nếu dừng ở đây, cả hai đều có thể trống.'],
    ['Công bố xong','B','B','B','Hai view đã khớp mã mới. Vẫn cần kiểm tra phiên bản riêng của từng bảng và đối chiếu số liệu.']
  ];
  const rows=phases.map(([label,active,salesVersion,productVersion],i)=>{
    const result=v=>'<span class="rc-result'+(v===active?'':' empty')+'">'+v+' · '+(v===active?'đọc kỳ '+v:'trả rỗng')+'</span>';
    return '<tr'+(i===1?' class="current"':'')+'><td><button data-phase="'+i+'" aria-pressed="'+(i===1)+'">'+
      label+'</button></td><td>'+active+'</td><td>'+result(salesVersion)+'</td><td>'+result(productVersion)+'</td></tr>';
  }).join('');
  return '<div class="rc-demo"><h3>Thử dừng ở từng bước công bố</h3>'+
    paragraph('Chọn một mốc để xem hai báo cáo. A là mã công bố cũ, B là mã mới. Giả sử từng phiên bản bảng vẫn đọc được và có dữ liệu.')+
    '<div class="rc-scroll"><table><thead><tr><th>Mốc dừng</th><th>Mã chung</th><th>Doanh thu</th><th>Sản phẩm</th></tr></thead><tbody>'+rows+'</tbody></table></div>'+
    '<div aria-live="polite">'+phases.map((row,i)=>'<p data-explain="'+i+'"'+(i===1?'':' hidden')+'>'+esc(row[4])+'</p>').join('')+'</div></div>';
}
function drill(page,key){
  const selected=key!==''&&Object.hasOwn(failures,key)&&Array.isArray(failures[key])?+key:
    failures.findIndex(([,item,id])=>id===publish);
  const [name,item,id]=failures[selected];
  const groups=['Báo cáo BI','PostgreSQL','Staging','Bronze','Silver','Gold','Airflow','Iceberg','Hạ tầng'];
  const menu=groups.map(group=>'<section><div class="label">'+esc(group)+'</div>'+
    failures.map(([title,entry],i)=>entry.group!==group?'':'<a class="kpi-item'+(i===selected?' on':'')+'" data-case="'+i+
    '" href="#recovery/'+i+'"'+(i===selected?' aria-current="page"':'')+'>'+esc(title)+'</a>').join('')+'</section>').join('');
  const modes=Object.entries(recoveryLevels).map(([level,label])=>'<option value="'+level+'">'+label+'</option>').join('');
  const timeline=item.phase?'<div class="rc-timeline"><span>So sánh thời điểm lỗi</span>'+
    ['Trước công bố','Trong lúc công bố','Sau công bố'].map(label=>
      nav(page,failures.findIndex(([,entry])=>entry.phase===label),label,item.phase===label?'btn picked':'btn')).join('')+'</div>':'';
  const diagram=item.path.map((text,i)=>'<li><strong>'+['Điểm xuất phát','Có thể ảnh hưởng','Cần xác minh'][i]+'</strong>'+esc(text)+'</li>').join('');
  const query=graph.atlas.recovery.queries[item.query];
  const sql=query?fold('SQL kiểm tra · '+query[0],paragraph(query[1])+codeSnippet(query[2])+
    '<small>Mẫu chỉ đọc. Thay mã, ngày và tên bảng theo sự cố. Chỉ dùng tài khoản đã được phép. Atlas không gửi truy vấn.</small>'):'';
  const section=(label,text)=>'<h3>'+label+'</h3>'+paragraph(text);
  const reading=[id,item.other].map(k=>source(k,title(k)+' ↗')).join(' · ');
  const replayExample=id===replay?'<div class="rc-window"><h3>Ví dụ đọc bù theo giờ Việt Nam</h3>'+
    paragraph('Kỳ 03 giờ ngày 3 đến 03 giờ ngày 4 tháng 4 đọc lùi thêm một kỳ, nên bắt đầu lấy từ 03 giờ ngày 2. Muốn lấy thay đổi ngày 1, có thể đề nghị khoảng dưới đây trong cấu hình của lượt có kỳ hợp lệ.')+
    codeSnippet('{"replay":["2026-04-01T03:00:00+07:00","2026-04-03T03:00:00+07:00"]}','json')+
    paragraph('Chỉ phần từ 03 giờ ngày 1 đến trước 03 giờ ngày 2 được đọc thêm. Phần trùng ngày 2–3 đã có trong lượt thường. Nếu toàn bộ đề nghị nằm trong lượt thường, replay không thêm dữ liệu.')+'</div>':'';
  const guide=fold('Chọn thử lại, nạp bù hay dựng lại?',
    section('Thử lại (retry)','Dùng khi lỗi tạm thời đã hết, đầu vào vẫn đúng kỳ và việc ghi lặp an toàn. Nếu mất phản hồi lúc ghi, kiểm tra kết quả lần trước trước khi thử lại.')+
    section('Nạp bù (replay)','Dùng cho thay đổi nguồn đã lưu nhưng nằm trước khoảng trích thông thường. Cần mốc có múi giờ và một lượt tăng dần có kỳ hợp lệ. Nạp bù không ép mọi bảng phía sau tính lại.')+
    section('Chạy bù một kỳ bị thiếu (backfill)','Với kỳ lịch bị bỏ qua, kiểm tra cả lượt danh mục full_daily và lượt tăng dần incremental_daily có cùng ngày logic và khoảng dữ liệu. Tránh để sync cùng ghi khi chạy bù nhiều kỳ.')+
    section('Dựng lại bảng hoặc khởi tạo (init)','Nếu dữ liệu gốc đã đúng, kiểm tra bảng phía sau và mốc lọc của nó trước. Khi thiếu lịch sử trên diện rộng hoặc không còn mốc đáng tin, đánh giá phương án dựng lại từ nguồn đã xác minh. Init nạp lại trên phạm vi rộng, cần sao lưu, tạm dừng các lượt ghi cạnh tranh và đối soát trước công bố.')+
    source('tasks.oltp.staging_incremental','Xem cửa sổ đọc')+' · '+source(dag('init'),'Xem DAG khởi tạo'));
  return '<div class="kpi-layout rc-layout"><nav class="kpi-side" aria-label="Kịch bản sự cố">'+
    '<input class="kpi-search" id="rcSearch" type="search" aria-label="Tìm sự cố" placeholder="Tìm tên, dấu hiệu, lỗi trong log…" value="'+esc(recoveryFilter.text)+'">'+
    '<select id="rcLevel" aria-label="Khả năng phục hồi"><option value="">Mọi cách xử lý</option>'+modes+'</select>'+
    '<div class="kpi-items" id="rcList">'+menu+'</div><small id="rcCount" class="kpi-count" aria-live="polite"></small></nav>'+
    '<div class="kpi-main" id="rcMain">'+card(timeline+'<div class="row"><span class="label">'+esc(item.group)+' · Tình huống giả định</span>'+
    '<span class="rc-mode '+item.level+'">'+recoveryLevels[item.level]+'</span></div><h2>'+esc(name)+'</h2>'+paragraph(item.example)+
    '<ol class="rc-path">'+diagram+'</ol>'+nav('impact',item.model,'Xem phạm vi của '+title(item.model)+' →','btn')+
    (item.phase&&id===publish?publicationDemo():'')+section('Vì sao xảy ra?',item.cause)+section('Dấu hiệu cần tìm',item.signal)+
    '<div class="kpi-formula"><strong>Hệ thống làm gì?</strong> '+esc(item.response)+'</div>'+replayExample)+
    card('<h2>Các bước xử lý thủ công</h2>'+paragraph('Đánh dấu để tự theo dõi khi đọc. Atlas không thực thi các bước này.')+
    '<div class="rc-tasks">'+item.steps.map((step,i)=>'<label><input type="checkbox"><span><b>'+(i+1)+'.</b> '+esc(step)+'</span></label>').join('')+'</div>'+
    section('Khi nào có thể kết luận đã phục hồi?',item.verify)+sql+guide)+
    card('<h2>Đọc mã liên quan</h2><div class="rc-links">'+reading+'</div>'+
      nav('impact',id,'Ảnh hưởng từ mã nguồn','btn')+nav('catalog',item.model,'Danh mục bảng','btn')+
      (nodes[item.model].kind==='PostgreSQL'?'':nav('quality',item.model,'Kiểm tra chất lượng','btn'))+
      section('Đề xuất cải thiện',item.improve))+'</div></div>';
}
function mountRecovery(){
  const list=$('rcList'),search=$('rcSearch'),level=$('rcLevel');
  const normalize=s=>s.toLowerCase().normalize('NFD').replace(/\p{M}/gu,'').replaceAll('đ','d');
  const filter=()=>{
    recoveryFilter.text=search.value;
    recoveryFilter.level=level.value;
    const q=normalize(search.value.trim());
    let count=0;
    for(const link of list.querySelectorAll('a')){
      const [name,item,id]=failures[link.dataset.case];
      const content=[name,id,...Object.values(item)].flat().join(' ');
      link.hidden=Boolean(level.value&&level.value!==item.level)||!normalize(content).includes(q);
      if(!link.hidden)count++;
    }
    for(const group of list.children)group.hidden=!group.querySelector('a:not([hidden])');
    $('rcCount').textContent=count?count+' / '+failures.length+' tình huống':'Không tìm thấy. Thử bỏ bộ lọc hoặc đổi từ khóa.';
  };
  level.value=recoveryFilter.level;
  search.oninput=level.onchange=filter;
  search.onkeydown=e=>{
    if(e.key==='Enter')list.querySelector('a:not([hidden])')?.click();
  };
  filter();
  const active=list.querySelector('.on');
  if(active.hidden){search.value=level.value='';filter()}
  if(active.offsetTop+active.offsetHeight>list.clientHeight)list.scrollTop=active.offsetTop-list.clientHeight/2;
  $('rcMain').onclick=e=>{
    const button=e.target.closest('[data-phase]');
    if(!button)return;
    for(const b of $('rcMain').querySelectorAll('[data-phase]')){
      b.setAttribute('aria-pressed',String(b===button));
      b.closest('tr').classList.toggle('current',b===button);
    }
    for(const p of $('rcMain').querySelectorAll('[data-explain]'))p.hidden=p.dataset.explain!==button.dataset.phase;
  };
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
const impGroups=[
  {id:'data',label:'Bảng & Model',color:'#0d9488'},
  {id:'test',label:'Kiểm tra chất lượng',color:'#d97706'},
  {id:'board',label:'Dashboard BI',color:'#7c3aed'},
  {id:'bi_detail',label:'Lớp BI chi tiết',color:'#9333ea'},
  {id:'ops',label:'Điều phối & Nạp',color:'#2563eb'},
  {id:'code',label:'Ứng dụng & Mã nguồn',color:'#4f46e5'}
];
const impGroupMap=Object.fromEntries(impGroups.map(g=>[g.id,g]));
const impState={
  root:null,
  kind:'all',
  maxDepth:0,
  groups:new Set(['data','test','board','ops','code']),
  selected:null,
  wide:false,
  panelWidth:null,
  positions:{},
  tx:40,ty:68,scale:0.85,
  cleanup:null
};
function impKindGroup(n){
  if(!n)return 'ops';
  if(['PostgreSQL','Staging','Bronze','Silver','Gold'].includes(n.kind))return 'data';
  if(['Hàm','API','Lớp'].includes(n.kind))return 'code';
  return 'ops';
}
function impGroupOf(k){
  if(k.startsWith('board:'))return 'board';
  if(k.startsWith('view:')||k.startsWith('ds:')||k.startsWith('chart:'))return 'bi_detail';
  if(k.startsWith('test:')||nodes[k]?.path.startsWith('dbt/tests/'))return 'test';
  if(catalog[k])return 'data';
  if(nodes[k]?.path.startsWith('airflow/'))return 'ops';
  return 'code';
}
function impLabelOf(k){
  if(k.startsWith('board:'))return bi.dashboards[k.slice(6)][0];
  if(k.startsWith('ds:'))return k.slice(3);
  if(k.startsWith('view:'))return 'bi_'+k.slice(5);
  if(k.startsWith('chart:')){
    const [,bKey,idx]=k.split(':');
    return bi.dashboards[bKey]?.[1]?.[+idx]?.[0]||k;
  }
  if(k.startsWith('test:'))return k.split(':')[2]+' · '+k.split(':')[1];
  return nodes[k]?title(k):(names[k]||k);
}
function impMetaOf(k,boardChartMap){
  if(k.startsWith('board:')){
    const bKey=k.slice(6),cnt=boardChartMap.get(bKey)?.length||0;
    return {badge:'BI',sub:cnt?cnt+' biểu đồ bị ảnh hưởng':bi.dashboards[bKey][1].length+' biểu đồ'};
  }
  if(k.startsWith('ds:'))return {badge:'DS',sub:'Dataset Superset'};
  if(k.startsWith('view:'))return {badge:'VIEW',sub:'View theo snapshot'};
  if(k.startsWith('chart:'))return {badge:'CHART',sub:'Biểu đồ Superset'};
  if(k.startsWith('test:')){
    const [,model,col,rule]=k.split(':');
    return {badge:'TEST',sub:(nodes[model]?title(model):model)+' · '+col};
  }
  const n=nodes[k];
  if(!n)return {badge:'NODE',sub:''};
  const badge=n.kind==='Gold'?(n.path.endsWith('.csv')?'SEED':n.name.split('_')[0].toUpperCase()):n.kind;
  return {badge,sub:n.route||n.path.split('/').slice(-2).join('/')};
}
function buildImpactGraph(rootKey){
  const map=dependencyMap(true,true);
  const downstream=walk(rootKey,map);
  const boardChartMap=new Map();
  for(const [k] of downstream){
    if(k.startsWith('chart:')){
      const [,bKey,idx]=k.split(':');
      const label=bi.dashboards[bKey]?.[1]?.[+idx]?.[0];
      if(label)(boardChartMap.get(bKey)??boardChartMap.set(bKey,[]).get(bKey)).push(label);
    }
  }
  const visible=new Set([rootKey]);
  for(const [k,path] of downstream){
    const g=impGroupOf(k);
    if(!impState.groups.has(g))continue;
    if(impState.maxDepth>0&&path.length>impState.maxDepth)continue;
    visible.add(k);
  }
  const activeEdges=[];
  const edgeSeen=new Set();
  const pushEdge=(from,to,reason)=>{
    if(from===to||!visible.has(from)||!visible.has(to))return;
    const sig=from+'->'+to;
    if(edgeSeen.has(sig))return;
    edgeSeen.add(sig);
    activeEdges.push({from,to,reason});
  };
  for(const start of visible){
    const visited=new Set([start]);
    const queue=(map.get(start)||[]).map(([next,reason])=>[next,reason]);
    while(queue.length){
      const [next,reason]=queue.shift();
      if(visible.has(next)){
        pushEdge(start,next,reason);
      }else if(!visited.has(next)){
        visited.add(next);
        for(const [nxt,rsn] of map.get(next)||[])queue.push([nxt,rsn]);
      }
    }
  }
  // Compute display column (hop) on the visible bridged graph so dashboards sit right after Gold when bi_detail is hidden.
  const outVis=new Map();
  for(const e of activeEdges)(outVis.get(e.from)??outVis.set(e.from,[]).get(e.from)).push(e.to);
  const hop=new Map([[rootKey,0]]);
  const q=[rootKey];
  for(const cur of q){
    for(const nxt of outVis.get(cur)||[]){
      if(!hop.has(nxt)){hop.set(nxt,hop.get(cur)+1);q.push(nxt)}
    }
  }
  let maxH=0;
  for(const h of hop.values())if(h>maxH)maxH=h;
  const nodesList=[...visible].map(id=>{
    const col=hop.get(id)??Math.min(downstream.get(id)?.length||1,maxH+1);
    const group=impGroupOf(id);
    const rawHop=id===rootKey?0:(downstream.get(id)?.length||col);
    return {id,group,col,rawHop,label:impLabelOf(id),...impMetaOf(id,boardChartMap)};
  });
  // Keep forward/lateral edges so the tree reads cleanly left-to-right.
  const nodeMap=Object.fromEntries(nodesList.map(n=>[n.id,n]));
  const edgesList=activeEdges.filter(e=>nodeMap[e.from].col<=nodeMap[e.to].col);
  return {nodesList,edgesList,nodeMap,downstream,boardChartMap};
}
function computeImpactLayout(rootKey,nodesList,edgesList,reset){
  const W=214,H=66,COL_GAP=115,ROW_GAP=16;
  const byCol=new Map();
  for(const n of nodesList)(byCol.get(n.col)??byCol.set(n.col,[]).get(n.col)).push(n);
  const inc=new Map();
  for(const e of edgesList)(inc.get(e.to)??inc.set(e.to,[]).get(e.to)).push(e.from);
  const cols=[...byCol.keys()].sort((a,b)=>a-b);
  const placed=new Map();
  const lanes=[];
  const groupRank=Object.fromEntries(impGroups.map((g,i)=>[g.id,i]));
  for(const c of cols){
    const items=byCol.get(c);
    const x=c*(W+COL_GAP);
    if(c>0){
      items.sort((a,b)=>{
        const avg=id=>{
          const ps=(inc.get(id)||[]).filter(p=>placed.has(p));
          return ps.length?ps.reduce((s,p)=>s+placed.get(p),0)/ps.length:1e9;
        };
        return avg(a.id)-avg(b.id)||(groupRank[a.group]-groupRank[b.group])||a.label.localeCompare(b.label);
      });
    }
    const label=c===0?'Điểm bắt đầu':c===1?'Bước 1 · Trực tiếp ('+items.length+')':'Bước '+c+' ('+items.length+')';
    lanes.push({x,label,color:c===0?'#0f3a47':c===1?'#0d9488':'#475f77'});
    items.forEach((n,i)=>{
      const y=i*(H+ROW_GAP);
      placed.set(n.id,y);
      if(reset||!impState.positions[n.id])impState.positions[n.id]={x,y};
    });
  }
  return {lanes,W,H};
}
function impactInspectorHtml(id,rootKey,g){
  const item=g.nodeMap[id];
  if(!item)return '';
  const grp=impGroupMap[item.group];
  const isRoot=id===rootKey;
  const hopLabel=isRoot?'Điểm bắt đầu':item.rawHop===1?'Trực tiếp · 1 bước':item.rawHop+' bước';
  const headBtns='<div class="cv-panel-head-btns">'+
    '<button class="cv-panel-close" data-imp-action="wide" title="Mở rộng / Thu gọn bảng chi tiết">'+(impState.wide?'⤡':'⤢')+'</button>'+
    '<button class="cv-panel-close" data-imp-action="close" title="Đóng">✕</button></div>';
  const headMeta='<span class="cv-tag" style="color:'+grp.color+'">'+esc(grp.label)+'</span> <span class="'+(isRoot||item.rawHop===1?'imp-hop-direct':'imp-hop')+'">'+esc(hopLabel)+'</span>';

  let body='<div class="cv-panel-actions">';
  if(!isRoot&&nodes[id])body+=nav('impact',id,'Đặt làm điểm bắt đầu','btn on');
  if(nodes[id])body+=source(id,'Mở mã nguồn')+' ';
  if(catalog[id])body+=nav('catalog',id,'Danh mục bảng','btn')+nav('quality',id,'Chất lượng','btn');
  else if(id.startsWith('board:')||id.startsWith('ds:'))body+=nav('catalog',id,'Xem trên sơ đồ','btn');
  else if(id.startsWith('test:'))body+=nav('quality','','Xem kiểm tra','btn');
  body+='</div>';

  if(id.startsWith('board:')){
    const bKey=id.slice(6);
    const affectedCharts=g.boardChartMap.get(bKey)||[];
    body+='<p><strong>Dashboard Superset:</strong> '+esc(bi.dashboards[bKey][0])+'</p>';
    if(affectedCharts.length){
      body+='<h3>Biểu đồ bị ảnh hưởng ('+affectedCharts.length+')</h3>'+affectedCharts.map(c=>'<p>• '+esc(c)+'</p>').join('');
    }
  }else if(id.startsWith('test:')){
    const [,model,col,rule]=id.split(':');
    const [dim,cond]=ruleText[rule]||['Chưa phân loại','Đọc điều kiện vi phạm trong mã kiểm tra.'];
    body+='<p><strong>Kiểm tra '+esc(rule)+'</strong> ('+esc(dim)+') trên cột <code>'+esc(col)+'</code> của '+esc(names[model]||model)+'.</p><p>'+esc(cond)+'</p>';
  }else if(nodes[id]){
    const n=nodes[id];
    if(n.route)body+='<p><code>'+esc(n.route)+'</code></p>';
    if(n.purpose){
      body+='<p>'+esc(n.purpose)+'</p>';
      if(n.output)body+='<p><small><strong>Đầu ra:</strong> '+esc(n.output)+'</small></p>';
    }else if(catalog[id]){
      const info=catalog[id],spec=nodes['bronze.'+n.name]?.spec;
      if(info.pk||spec?.pk)body+='<p><strong>Khóa / Grain:</strong> <code>'+esc(info.pk||spec.pk)+'</code></p>';
      body+='<p><small>'+Object.keys(info.columns).length+' cột · '+esc(n.path)+'</small></p>';
    }else if(n.path.startsWith('dbt/tests/')){
      const [,cond]=ruleText[n.name]||['','Kiểm tra SQL liên bảng chặn công bố Gold.'];
      body+='<p>'+esc(cond)+'</p>';
    }else{
      body+='<p><small>'+esc(n.path)+'</small></p>';
    }
  }

  if(!isRoot){
    const chain=g.downstream.get(id)||[];
    if(chain.length){
      body+='<h3>Đường ảnh hưởng từ điểm bắt đầu ('+chain.length+' bước)</h3><div class="imp-chain">';
      body+=chain.map(([next,reason],i)=>{
        const stepBtn=g.nodeMap[next]?'<button class="cv-rel" data-imp-jump="'+esc(next)+'">'+esc(impLabelOf(next))+'</button>':'<strong>'+esc(impLabelOf(next))+'</strong>';
        return '<div class="imp-chain-step"><span>'+(i+1)+'.</span><small>'+esc(reason)+'</small><span>→</span>'+stepBtn+'</div>';
      }).join('')+'</div>';
    }
  }

  const uniq=arr=>[...new Set(arr)];
  const relChips=arr=>uniq(arr).map(k=>'<button class="cv-rel" data-imp-jump="'+esc(k)+'"><span class="dot" style="background:'+(impGroupMap[g.nodeMap[k]?.group]?.color||'#64748b')+';width:7px;height:7px;border-radius:50%"></span>'+esc(impLabelOf(k))+'</button>').join('')||'<small>Không có trong chế độ lọc hiện tại</small>';
  const upDirect=g.edgesList.filter(e=>e.to===id).map(e=>e.from);
  const downDirect=g.edgesList.filter(e=>e.from===id).map(e=>e.to);
  if(!isRoot)body+='<h3>Nhận ảnh hưởng từ ('+uniq(upDirect).length+')</h3><div class="cv-rel-list">'+relChips(upDirect)+'</div>';
  body+='<h3>Ảnh hưởng tiếp theo ('+uniq(downDirect).length+')</h3><div class="cv-rel-list">'+relChips(downDirect)+'</div>';

  return '<div class="cv-panel-head"><div>'+headMeta+'<h2>'+esc(item.label)+'</h2></div>'+headBtns+'</div><div class="cv-panel-body">'+body+'</div>';
}
function impSelectOptionsHtml(rootKey){
  const kindOrder=['DAG','PostgreSQL','Staging','Bronze','Silver','Gold','API','Hàm','Macro','Lớp','dbt','Module','SQL','Tệp','Notebook'];
  const groups={};
  for(const k of ids){
    const n=nodes[k];
    if(k!==rootKey&&impState.kind!=='all'&&impKindGroup(n)!==impState.kind)continue;
    (groups[n.kind]??=[]).push(k);
  }
  const ordered=Object.keys(groups).sort((a,b)=>(kindOrder.indexOf(a)===-1?99:kindOrder.indexOf(a))-(kindOrder.indexOf(b)===-1?99:kindOrder.indexOf(b)));
  return ordered.map(kind=>{
    const items=groups[kind].sort((a,b)=>(names[a]||a).localeCompare(names[b]||b));
    return '<optgroup label="'+esc(kind)+' ('+items.length+')">'+
      items.map(k=>'<option value="'+esc(k)+'"'+(k===rootKey?' selected':'')+'>'+esc(names[k]||k)+'</option>').join('')+
    '</optgroup>';
  }).join('');
}
function inspect(page,key){
  if(!Object.hasOwn(nodes,key))key='postgres.orders';
  const kinds=[['all','Tất cả'],['data','Bảng'],['code','Hàm'],['ops','DAG']];
  const depths=[[0,'Tất cả bước'],[1,'Chỉ trực tiếp (1 bước)'],[2,'Tối đa 2 bước'],[3,'Tối đa 3 bước']];
  return '<div class="cv-head"><div class="cv-head-left"><span class="label">Kiểm tra và vận hành</span><h1>Phạm vi ảnh hưởng</h1><small class="mute" id="impStats"></small></div></div>'+
    '<div class="cv-bar">'+
      '<div class="dq-pills" id="impKindPills">'+kinds.map(([id,lbl])=>
        '<button class="dq-pill'+(impState.kind===id?' on':'')+'" data-imp-kind="'+id+'">'+lbl+'</button>'
      ).join('')+'</div>'+
      '<select id="impPick" aria-label="Chọn điểm bắt đầu">'+impSelectOptionsHtml(key)+'</select>'+
      '<div class="imp-search-wrap"><input id="impSearch" type="search" placeholder="Lọc nhanh tên…" autocomplete="off"><div class="imp-menu" id="impMenu" hidden></div></div>'+
      '<select id="impDepth" aria-label="Độ sâu">'+depths.map(([v,lbl])=>'<option value="'+v+'" '+(impState.maxDepth===v?'selected':'')+'>'+lbl+'</option>').join('')+'</select>'+
      '<div class="cv-chips" id="impGroupChips"></div>'+
    '</div>'+
    '<div class="cv-workspace">'+
      '<div class="cv-stage" id="impStage">'+
        '<div class="cv-world" id="impWorld"><svg class="cv-svg" id="impSvg"></svg><div id="impLanes"></div><div id="impNodes"></div></div>'+
        '<div class="cv-controls">'+
          '<button id="impZoomOut" title="Thu nhỏ (-)">−</button>'+
          '<span class="cv-zoom-val" id="impZoomVal">100%</span>'+
          '<button id="impZoomIn" title="Phóng to (+)">+</button>'+
          '<button id="impFit" title="Vừa màn hình (0)">Vừa khung</button>'+
          '<button id="impReset" title="Sắp xếp lại vị trí">Sắp xếp lại</button>'+
        '</div>'+
        '<div class="cv-hint">Kéo nền để di chuyển · Lăn chuột để thu phóng · Kéo thẻ để sắp xếp · Bấm thẻ xem đường ảnh hưởng</div>'+
      '</div>'+
      '<div class="cv-resize" id="impResize" hidden title="Kéo để chỉnh độ rộng bảng chi tiết"></div>'+
      '<div class="cv-panel" id="impPanel" hidden></div>'+
    '</div>';
}
function mountImpact(rootKey){
  if(impState.cleanup){impState.cleanup();impState.cleanup=null}
  if(!Object.hasOwn(nodes,rootKey))rootKey='postgres.orders';
  if(impState.root!==rootKey){
    impState.root=rootKey;
    impState.positions={};
    impState.selected=rootKey;
  }
  const stage=$('impStage'),world=$('impWorld'),svgEl=$('impSvg'),lanesEl=$('impLanes'),nodesEl=$('impNodes');
  const panel=$('impPanel'),resizeEl=$('impResize'),zoomVal=$('impZoomVal'),statsEl=$('impStats');
  const chipsEl=$('impGroupChips'),kindPills=$('impKindPills'),searchEl=$('impSearch'),menuEl=$('impMenu');
  if(!stage||!world||!panel)return;
  let curGraph={nodesList:[],edgesList:[],nodeMap:{},downstream:new Map(),boardChartMap:new Map()};
  let layoutInfo={lanes:[],W:214,H:66};
  let edgePaths=[];
  let spaceDown=false;

  const syncPanelWidth=()=>{
    panel.classList.toggle('wide',impState.wide);
    panel.style.width=!impState.wide&&impState.panelWidth?impState.panelWidth+'px':'';
  };
  const applyTransform=()=>{
    world.style.transform='translate('+impState.tx+'px,'+impState.ty+'px) scale('+impState.scale+')';
    const gap=Math.max(10,22*impState.scale);
    stage.style.backgroundSize=gap+'px '+gap+'px';
    stage.style.backgroundPosition=(impState.tx%gap)+'px '+(impState.ty%gap)+'px';
    zoomVal.textContent=Math.round(impState.scale*100)+'%';
  };
  const fitView=()=>{
    const list=curGraph.nodesList.map(n=>n.id).filter(id=>impState.positions[id]);
    if(!list.length)return;
    let minX=Infinity,minY=Infinity,maxX=-Infinity,maxY=-Infinity;
    for(const id of list){
      const p=impState.positions[id];
      minX=Math.min(minX,p.x);minY=Math.min(minY,p.y-46);
      maxX=Math.max(maxX,p.x+layoutInfo.W);maxY=Math.max(maxY,p.y+layoutInfo.H);
    }
    const r=stage.getBoundingClientRect();
    const pad=48,bw=Math.max(1,maxX-minX),bh=Math.max(1,maxY-minY);
    impState.scale=Math.max(0.18,Math.min(1.05,Math.min((r.width-pad*2)/bw,(r.height-pad*2)/bh)));
    impState.tx=(r.width-bw*impState.scale)/2-minX*impState.scale;
    impState.ty=(r.height-bh*impState.scale)/2-minY*impState.scale;
    applyTransform();
  };
  const centerOn=(id,minScale=0.85)=>{
    const p=impState.positions[id];
    if(!p)return;
    const r=stage.getBoundingClientRect();
    impState.scale=Math.max(impState.scale,minScale);
    impState.tx=r.width/2-(p.x+layoutInfo.W/2)*impState.scale;
    impState.ty=r.height/2-(p.y+layoutInfo.H/2)*impState.scale;
    applyTransform();
  };
  const zoomAt=(factor,cx,cy)=>{
    const next=Math.max(0.15,Math.min(2.5,impState.scale*factor));
    const ratio=next/impState.scale;
    impState.tx=cx-(cx-impState.tx)*ratio;
    impState.ty=cy-(cy-impState.ty)*ratio;
    impState.scale=next;
    applyTransform();
  };
  const updateSelectionStyles=()=>{
    const sel=impState.selected;
    const lin=sel?canvasLineage(sel,curGraph.edgesList):{up:new Set(),down:new Set()};
    for(const el of nodesEl.children){
      const id=el.dataset.id;
      el.classList.toggle('root',id===rootKey);
      el.classList.toggle('sel',id===sel);
      el.classList.toggle('up',Boolean(sel&&id!==rootKey&&lin.up.has(id)));
      el.classList.toggle('down',Boolean(sel&&id!==rootKey&&lin.down.has(id)));
      el.classList.toggle('dim',Boolean(sel&&id!==sel&&!lin.up.has(id)&&!lin.down.has(id)));
    }
    for(const item of edgePaths){
      const e=item.edge;
      const isUp=Boolean(sel&&(e.to===sel||lin.up.has(e.to))&&lin.up.has(e.from));
      const isDown=Boolean(sel&&(e.from===sel||lin.down.has(e.from))&&lin.down.has(e.to));
      item.el.classList.toggle('up',isUp);
      item.el.classList.toggle('down',isDown);
      item.el.classList.toggle('dim',Boolean(sel&&!isUp&&!isDown));
      item.el.setAttribute('marker-end',isUp?'url(#impArrUp)':isDown?'url(#impArrDown)':'url(#impArr)');
    }
    if(sel&&curGraph.nodeMap[sel]){
      panel.hidden=false;
      resizeEl.hidden=false;
      syncPanelWidth();
      panel.innerHTML=impactInspectorHtml(sel,rootKey,curGraph);
    }else{
      panel.hidden=true;
      resizeEl.hidden=true;
      panel.innerHTML='';
    }
  };
  const updateEdgesFor=movedId=>{
    for(const item of edgePaths){
      if(!movedId||item.edge.from===movedId||item.edge.to===movedId){
        const a=impState.positions[item.edge.from],b=impState.positions[item.edge.to];
        if(a&&b)item.el.setAttribute('d',canvasEdgePath(a,b,layoutInfo.W,layoutInfo.H));
      }
    }
    syncSvgViewport(svgEl,impState.positions,curGraph.nodesList.map(n=>n.id),layoutInfo.W,layoutInfo.H);
  };
  const renderChips=()=>{
    chipsEl.innerHTML=impGroups.map(g=>
      '<button class="cv-chip '+(impState.groups.has(g.id)?'on':'')+'" data-imp-group="'+g.id+'"><span class="dot" style="background:'+g.color+'"></span>'+esc(g.label)+'</button>'
    ).join('');
  };
  const rebuild=(resetLayout=false,shouldFit=false)=>{
    curGraph=buildImpactGraph(rootKey);
    if(impState.selected&&!curGraph.nodeMap[impState.selected])impState.selected=rootKey;
    layoutInfo=computeImpactLayout(rootKey,curGraph.nodesList,curGraph.edgesList,resetLayout);
    const affected=curGraph.nodesList.length-1;
    statsEl.textContent=affected+' nút bị ảnh hưởng (trên tổng '+curGraph.downstream.size+') · '+curGraph.edgesList.length+' liên kết';
    lanesEl.innerHTML=layoutInfo.lanes.map(l=>
      '<div class="cv-lane" style="left:'+l.x+'px;border-color:'+l.color+'55;color:'+l.color+'">'+esc(l.label)+'</div>'
    ).join('');
    svgEl.innerHTML='<defs>'+
      '<marker id="impArr" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#94a3b8"/></marker>'+
      '<marker id="impArrUp" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#2563eb"/></marker>'+
      '<marker id="impArrDown" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#0d9488"/></marker>'+
      '</defs>';
    edgePaths=[];
    const frag=document.createDocumentFragment();
    for(const e of curGraph.edgesList){
      const a=impState.positions[e.from],b=impState.positions[e.to];
      if(!a||!b)continue;
      const p=document.createElementNS('http://www.w3.org/2000/svg','path');
      p.setAttribute('class','cv-edge');
      p.setAttribute('d',canvasEdgePath(a,b,layoutInfo.W,layoutInfo.H));
      p.setAttribute('marker-end','url(#impArr)');
      frag.appendChild(p);
      edgePaths.push({edge:e,el:p});
    }
    svgEl.appendChild(frag);
    syncSvgViewport(svgEl,impState.positions,curGraph.nodesList.map(n=>n.id),layoutInfo.W,layoutInfo.H);
    nodesEl.innerHTML=curGraph.nodesList.map(n=>{
      const p=impState.positions[n.id],grp=impGroupMap[n.group];
      return '<div class="cv-node" data-id="'+esc(n.id)+'" style="left:'+p.x+'px;top:'+p.y+'px;--c:'+grp.color+'">'+
        '<div class="cv-node-top"><span class="cv-tag">'+esc(n.id===rootKey?'Điểm bắt đầu':grp.label)+'</span><span class="cv-badge">'+esc(n.badge)+'</span></div>'+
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
    e.stopPropagation();e.preventDefault();
    resizing={sx:e.clientX,sw:panel.getBoundingClientRect().width};
    resizeEl.classList.add('active');
    resizeEl.setPointerCapture(e.pointerId);
  };
  resizeEl.onpointermove=e=>{
    if(!resizing)return;
    const maxW=Math.round(stage.parentElement.getBoundingClientRect().width*0.82);
    impState.wide=false;
    impState.panelWidth=Math.max(300,Math.min(maxW,Math.round(resizing.sw+(resizing.sx-e.clientX))));
    syncPanelWidth();
    const wideBtn=panel.querySelector('[data-imp-action="wide"]');
    if(wideBtn)wideBtn.textContent='⤢';
  };
  const endResize=()=>{if(!resizing)return;resizing=null;resizeEl.classList.remove('active')};
  resizeEl.onpointerup=endResize;
  resizeEl.onpointercancel=endResize;

  let interaction=null;
  stage.onpointerdown=e=>{
    if(e.target.closest('.cv-controls'))return;
    const cardEl=e.target.closest('.cv-node');
    if(cardEl&&!spaceDown&&e.button===0){
      const id=cardEl.dataset.id,p=impState.positions[id];
      interaction={type:'drag',id,el:cardEl,sx:e.clientX,sy:e.clientY,ox:p.x,oy:p.y,moved:false};
      cardEl.setPointerCapture(e.pointerId);
    }else if(e.button===0||e.button===1){
      interaction={type:'pan',sx:e.clientX,sy:e.clientY,otx:impState.tx,oty:impState.ty,moved:false};
      stage.classList.add('panning');
      stage.setPointerCapture(e.pointerId);
    }
  };
  stage.onpointermove=e=>{
    if(!interaction)return;
    const dx=e.clientX-interaction.sx,dy=e.clientY-interaction.sy;
    if(Math.hypot(dx,dy)>4)interaction.moved=true;
    if(interaction.type==='pan'){
      impState.tx=interaction.otx+dx;
      impState.ty=interaction.oty+dy;
      applyTransform();
    }else if(interaction.type==='drag'&&interaction.moved){
      interaction.el.classList.add('dragging');
      const nx=Math.round(interaction.ox+dx/impState.scale);
      const ny=Math.round(interaction.oy+dy/impState.scale);
      impState.positions[interaction.id]={x:nx,y:ny};
      interaction.el.style.left=nx+'px';
      interaction.el.style.top=ny+'px';
      updateEdgesFor(interaction.id);
    }
  };
  const endPointer=()=>{
    if(!interaction)return;
    const act=interaction;
    interaction=null;
    stage.classList.remove('panning');
    if(act.type==='drag'){
      act.el.classList.remove('dragging');
      if(!act.moved){impState.selected=act.id;updateSelectionStyles()}
    }else if(act.type==='pan'&&!act.moved){
      if(impState.selected){impState.selected=null;updateSelectionStyles()}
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
    zoomAt(e.deltaY<0?1.12:1/1.12,e.clientX-r.left,e.clientY-r.top);
  },{passive:false});

  $('impDepth').onchange=e=>{impState.maxDepth=+e.target.value;impState.positions={};rebuild(true,true)};
  chipsEl.onclick=e=>{
    const btnEl=e.target.closest('[data-imp-group]');
    if(!btnEl)return;
    const gid=btnEl.dataset.impGroup;
    if(impState.groups.has(gid)){if(impState.groups.size>1)impState.groups.delete(gid)}
    else impState.groups.add(gid);
    impState.positions={};
    rebuild(true,true);
  };
  $('impZoomIn').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1.22,r.width/2,r.height/2)};
  $('impZoomOut').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1/1.22,r.width/2,r.height/2)};
  $('impFit').onclick=()=>fitView();
  $('impReset').onclick=()=>{impState.positions={};rebuild(true,true)};

  panel.onclick=e=>{
    const act=e.target.closest('[data-imp-action]')?.dataset.impAction;
    if(act==='wide'){
      impState.wide=!impState.wide;
      syncPanelWidth();
      const wideBtn=panel.querySelector('[data-imp-action="wide"]');
      if(wideBtn)wideBtn.textContent=impState.wide?'⤡':'⤢';
      return;
    }
    if(act==='close'){impState.selected=null;updateSelectionStyles();return}
    const target=e.target.closest('[data-imp-jump]')?.dataset.impJump;
    if(target&&curGraph.nodeMap[target]){
      impState.selected=target;
      updateSelectionStyles();
      centerOn(target,0.92);
    }
  };

  const renderSearch=()=>{
    const q=searchEl.value.trim().toLowerCase();
    if(!q){menuEl.hidden=true;return}
    const hits=[];
    for(const k of ids){
      const n=nodes[k];
      if(impState.kind!=='all'&&impKindGroup(n)!==impState.kind)continue;
      const t=(title(k)||'').toLowerCase();
      const hay=((names[k]||'')+' '+k+' '+n.path+' '+(n.route||'')).toLowerCase();
      const rank=t===q?0:t.startsWith(q)?1:t.includes(q)?2:hay.includes(q)?3:4;
      if(rank<4)hits.push({k,rank});
    }
    hits.sort((a,b)=>a.rank-b.rank||(names[a.k]||a.k).localeCompare(names[b.k]||b.k));
    menuEl.innerHTML=hits.slice(0,24).map(({k})=>
      '<button data-imp-pick="'+esc(k)+'"><strong>'+esc(names[k]||k)+'</strong><small>'+esc(nodes[k].kind)+' · '+esc(nodes[k].path.split('/').pop())+'</small></button>'
    ).join('')||'<small style="padding:6px 8px;display:block">Không tìm thấy đối tượng phù hợp.</small>';
    menuEl.hidden=false;
  };
  $('impPick').onchange=e=>{if(e.target.value)location.hash='impact/'+encodeURIComponent(e.target.value)};
  kindPills.onclick=e=>{
    const b=e.target.closest('[data-imp-kind]');
    if(!b)return;
    impState.kind=b.dataset.impKind;
    for(const p of kindPills.querySelectorAll('.dq-pill'))p.classList.toggle('on',p===b);
    $('impPick').innerHTML=impSelectOptionsHtml(rootKey);
    if(searchEl.value.trim())renderSearch();
  };
  searchEl.oninput=renderSearch;
  searchEl.onkeydown=e=>{
    if(e.key==='Enter')menuEl.querySelector('[data-imp-pick]')?.click();
    if(e.key==='Escape'){menuEl.hidden=true;searchEl.blur()}
  };
  menuEl.onclick=e=>{
    const b=e.target.closest('[data-imp-pick]');
    if(b){menuEl.hidden=true;location.hash='impact/'+encodeURIComponent(b.dataset.impPick)}
  };

  const onKeyDown=e=>{
    if($('study').hidden||e.target.tagName==='INPUT'||e.target.tagName==='SELECT')return;
    if(e.code==='Space'){spaceDown=true;stage.style.cursor='grab'}
    else if(e.key==='='||e.key==='+'){const r=stage.getBoundingClientRect();zoomAt(1.2,r.width/2,r.height/2)}
    else if(e.key==='-'){const r=stage.getBoundingClientRect();zoomAt(1/1.2,r.width/2,r.height/2)}
    else if(e.key==='0'){fitView()}
    else if(e.key==='Escape'&&impState.selected){impState.selected=null;updateSelectionStyles()}
  };
  const onKeyUp=e=>{if(e.code==='Space'){spaceDown=false;stage.style.cursor=''}};
  const onDocClick=e=>{if(!e.target.closest('.imp-search-wrap'))menuEl.hidden=true};
  window.addEventListener('keydown',onKeyDown);
  window.addEventListener('keyup',onKeyUp);
  document.addEventListener('click',onDocClick);
  impState.cleanup=()=>{
    window.removeEventListener('keydown',onKeyDown);
    window.removeEventListener('keyup',onKeyUp);
    document.removeEventListener('click',onDocClick);
  };

  rebuild(Object.keys(impState.positions).length===0,true);
}
const columnNotes={
  public_id:'UUID công khai để API nhận diện bản ghi, duy nhất trong bảng nguồn',
  product_public_id_snapshot:'UUID công khai của sản phẩm được lưu lúc đặt hàng',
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
function publicIdGuide(n){
  if(n.kind!=='PostgreSQL')return '';
  const {columns,pk}=catalog['postgres.'+n.name];
  if(!columns.public_id&&!['orders','cart_items'].includes(n.name))return '';
  const intro=columns.public_id?
    'Trong bảng <code>'+esc(n.name)+'</code>, <code>'+esc(pk)+'</code> là khóa chính để PostgreSQL nhận diện và nối các dòng. API có thể dùng <code>public_id</code> để chỉ đúng dòng đó mà không lộ số thứ tự nội bộ.':
    n.name==='orders'?'Khách tra đơn bằng <code>order_number</code>. Hệ thống dùng <code>order_id</code> để nối đơn với các dòng hàng nên bảng này không cần thêm một UUID công khai.':
    'Khi sửa giỏ hàng, khách chọn biến thể sản phẩm. Hệ thống tìm dòng theo giỏ của khách và biến thể đó, nên từng dòng giỏ không cần mã công khai riêng.';
  return fold(columns.public_id?'Vì sao có cả '+pk+' và public_id?':'Vì sao '+n.name+' không có public_id?',
    '<p>'+intro+'</p>'+
    '<p><strong>Ví dụ khi thêm áo vào giỏ</strong></p><ol>'+
    '<li>Khách chọn áo đen cỡ M. Ứng dụng gửi <code>variant_public_id</code>, tức UUID của đúng màu và cỡ này.</li>'+
    '<li>API '+source(api('cart.service._resolve_sellable_variant'),'tra UUID và kiểm tra áo còn được bán')+'. Giả sử dòng tìm được có <code>variant_id = 123</code>.</li>'+
    '<li>Hệ thống '+source(api('cart.service.set_item._work'),'tìm hoặc thêm dòng trong giỏ')+' bằng <code>cart_id</code> và <code>variant_id = 123</code>.</li></ol>'+
    '<p><strong>Vì sao dùng hai mã?</strong> UUID khó đoán hơn dãy 122, 123, 124. Khóa số BIGINT chiếm 8 byte so với 16 byte của UUID, giúp các bảng tham chiếu lưu khóa gọn hơn. Đổi lại, bảng gốc phải lưu thêm UUID và duy trì chỉ mục UNIQUE để ngăn trùng mã trong bảng.</p>'+
    '<p><strong>Biết mã có được xem dữ liệu không?</strong> Mã chỉ xác định bản ghi. Ví dụ, khi khách tra đơn bằng <code>order_number</code>, API vẫn '+source(api('orders.service.get_order_detail'),'kiểm tra đơn có thuộc khách đó không')+'.</p>');
}
function goldGuide(n){
  if(!n.rationale)return '';
  return '<h3>Lý do thiết kế</h3>'+paragraph(n.rationale)+
    '<h3>Câu hỏi nghiệp vụ</h3><ul>'+n.questions.map(q=>'<li>'+esc(q)+'</li>').join('')+'</ul>';
}
const dqBizGuide={
  sales_marts_agree:{
    title:'Khớp doanh thu & hoàn tiền giữa các mart',
    desc:'Đối chiếu doanh thu, tiền hoàn và giá vốn hàng trả về kho giữa fact_order_item, fact_order, mart_sales_daily, mart_product_sales_daily và refunds (cả tổng toàn chuỗi lẫn từng nhóm ngày hoàn × kênh × cửa hàng).'
  },
  orders_match_silver:{
    title:'Khớp số đơn & giá trị đặt hàng từ Silver lên Gold',
    desc:'Đảm bảo tổng số đơn và tổng total_vnd của silver.orders, fact_order và mart_orders_daily khớp nhau tuyệt đối.'
  },
  discount_allocation_conserves:{
    title:'Bảo toàn tiền giảm giá khi chia xuống từng dòng hàng',
    desc:'Tổng allocated_discount_vnd của các dòng trong fact_order_item phải bằng đúng tiền giảm giá của đơn trong fact_order, không thất thoát do làm tròn VND.'
  },
  inventory_matches_ledger:{
    title:'Khớp tồn kho cuối ngày với sổ biến động kho',
    desc:'Số dư closing_qty tại ngày hiện hành trong fact_inventory_daily phải bằng đúng tổng biến động quantity_delta cộng dồn từ silver.inventory_transactions theo từng vị trí × biến thể.'
  },
  inventory_daily_grain:{
    title:'Không trùng dòng tồn kho theo ngày & vị trí',
    desc:'Mỗi tổ hợp (inventory_date, location_type, store_key, variant_key) trong fact_inventory_daily chỉ xuất hiện duy nhất 1 dòng.'
  }
};
const dqState={rule:'all',q:''};
function quality(key){
  const sgKeys=keys.filter(k=>['Silver','Gold'].includes(nodes[k].kind));
  if(!sgKeys.includes(key))key='';
  const allBiz=rules.filter(r=>r.column==='Liên bảng');
  const allYaml=rules.filter(r=>r.column!=='Liên bảng');
  const silverCount=allYaml.filter(r=>r.rule==='matches_bronze').length;
  const goldYamlCount=allYaml.filter(r=>r.rule!=='matches_bronze').length;
  const bizRules=allBiz.filter(r=>!key||r.models.includes(key));
  const yamlRules=allYaml.filter(r=>!key||r.models.includes(key));

  const gates='<div class="dq-gates">'+
    card('<small>Chốt 1 · Khởi tạo</small><strong>reconcile</strong><p>Đối soát số dòng, tổng tiền và sổ kho giữa nguồn với Staging trước khi ghi Bronze.</p>'+source('lakehouse.oltp.reconcile.reconcile_table','Xem mã đối soát')).replace('class="box"','class="box dq-gate"')+
    card('<small>Chốt 2 · Tầng Silver</small><strong>'+silverCount+' bảng</strong><p>Kiểm tra matches_bronze để đảm bảo tập khóa Silver khớp 100% với Bronze.</p>'+source('dbt/tests/generic/matches_bronze.sql','Xem SQL kiểm tra')).replace('class="box"','class="box dq-gate"')+
    card('<small>Chốt 3 · Khóa &amp; giá trị Gold</small><strong>'+goldYamlCount+' phép kiểm</strong><p>Kiểm tra unique, not_null và accepted_values trên khóa chính và nhóm trạng thái.</p>'+source('dbt/models/oltp/gold.yml','Mở gold.yml')).replace('class="box"','class="box dq-gate"')+
    card('<small>Chốt 4 · Nghiệp vụ Gold</small><strong>'+allBiz.length+' test liên bảng</strong><p>Chạy mức error sau khi dựng Gold; sai lệch sẽ chặn công bố publish_gold.</p>'+source('tasks.dbt.gold_task_group','Xem gate công bố')).replace('class="box"','class="box dq-gate"')+
  '</div>';

  const filterBar='<div class="dq-bar">'+
    pick('quality',['',...sgKeys],key,k=>k?names[k]:'Tất cả model Silver & Gold')+
    (key?nav('quality','','Xem tất cả','btn')+nav('catalog',key,'Xem trên sơ đồ','btn'):'')+
  '</div>';

  const bizSection=bizRules.length?'<h2>Kiểm tra nghiệp vụ liên bảng ('+bizRules.length+')</h2><div class="dq-biz-grid">'+
    bizRules.map(r=>{
      const [dimension,fallback]=ruleText[r.rule]||['Chưa phân loại','Đọc điều kiện vi phạm trong mã kiểm tra.'];
      const guide=dqBizGuide[r.rule]||{title:r.rule,desc:fallback};
      return '<div class="box dq-biz-card">'+
        '<div class="dq-biz-head"><span class="pill">'+esc(dimension)+'</span><span class="dq-badge-err">chặn publish_gold</span></div>'+
        '<h3>'+esc(guide.title)+'</h3>'+
        '<div><code>'+esc(r.rule)+'</code></div>'+
        '<p>'+esc(guide.desc)+'</p>'+
        '<div class="dq-biz-foot">'+r.models.map(m=>nav('catalog',m,title(m),'btn')).join('')+source(r.path,'Mở SQL',1)+'</div>'+
      '</div>';
    }).join('')+'</div>':'';

  const ruleTypes=['all',...new Set(yamlRules.map(r=>r.rule))];
  const activeRule=ruleTypes.includes(dqState.rule)?dqState.rule:'all';
  const pills='<div class="dq-pills" id="dqPills">'+ruleTypes.map(rt=>{
    const count=rt==='all'?yamlRules.length:yamlRules.filter(r=>r.rule===rt).length;
    return '<button class="dq-pill'+(activeRule===rt?' on':'')+'" data-dq-rule="'+esc(rt)+'">'+(rt==='all'?'Tất cả':esc(rt))+' ('+count+')</button>';
  }).join('')+'</div>';

  const rowsHtml=yamlRules.map(r=>{
    const [,meaning]=ruleText[r.rule]||['','Đọc điều kiện vi phạm trong mã kiểm tra.'];
    const model=r.models[0];
    const shortFile=r.path.split('/').pop();
    const searchStr=(title(model)+' '+r.column+' '+r.rule+' '+meaning).toLowerCase();
    return '<tr data-rule="'+esc(r.rule)+'" data-search="'+esc(searchStr)+'">'+
      '<td>'+nav('catalog',model,title(model))+'</td>'+
      '<td><code>'+esc(r.column)+'</code></td>'+
      '<td><span class="pill">'+esc(r.rule)+'</span> <small class="mute">'+esc(meaning)+'</small></td>'+
      '<td>'+source(r.path,shortFile+' L'+r.line,r.line)+(r.rule==='matches_bronze'?' · '+source('dbt/tests/generic/matches_bronze.sql','SQL'):'')+'</td>'+
    '</tr>';
  }).join('');

  const yamlSection='<h2>Kiểm tra theo model &amp; cột (<span id="dqCount">'+yamlRules.length+'</span>/'+yamlRules.length+')</h2>'+
    '<div class="dq-bar">'+pills+'<input id="dqSearch" type="search" value="'+esc(dqState.q)+'" placeholder="Lọc theo model hoặc cột…"></div>'+
    (yamlRules.length?'<table class="dq-table" id="dqTable"><thead><tr><th>Model</th><th>Cột</th><th>Quy tắc</th><th>Khai báo</th></tr></thead><tbody>'+rowsHtml+'</tbody></table>':paragraph('Không có kiểm tra YAML trực tiếp cho model này.'));

  const dimensions=['Đầy đủ','Duy nhất','Hợp lệ','Nhất quán'];
  const coverage=sgKeys.map(k=>{
    const matches=rules.filter(r=>r.models.includes(k));
    return [nav('quality',k,title(k)),...dimensions.map(d=>{
      const count=matches.filter(r=>ruleText[r.rule]?.[0]===d).length;
      return count||'—';
    })];
  });
  const gaps=sgKeys.filter(k=>!rules.some(r=>r.models.includes(k)));
  return paragraph('Phạm vi quét gồm đối soát lúc Init, kiểm tra YAML Silver/Gold và 5 phép kiểm SQL liên bảng. Đây là khai báo tĩnh; dữ liệu thực tế chỉ được xác nhận khi Airflow chạy thành công.')+
    gates+filterBar+bizSection+yamlSection+
    fold('Ma trận phủ theo 4 chiều kiểm tra',paragraph('Hai chiều Chính xác thực tế và Kịp thời phụ thuộc dữ liệu lúc chạy nên không nằm trong phạm vi khai báo dbt tĩnh. Dấu — nghĩa là chưa có quy tắc trực tiếp.')+
      table(['Model',...dimensions],coverage))+
    fold('Model chưa thấy test trực tiếp · '+gaps.length,gaps.map(k=>nav('catalog',k,title(k),'btn')).join(''));
}
function mountQuality(){
  const tableEl=$('dqTable'),pillsEl=$('dqPills'),searchEl=$('dqSearch'),countEl=$('dqCount');
  if(!tableEl||!pillsEl||!searchEl)return;
  const apply=()=>{
    const q=dqState.q.trim().toLowerCase();
    const rule=pillsEl.querySelector('.dq-pill.on')?.dataset.dqRule||'all';
    let shown=0;
    for(const tr of tableEl.querySelectorAll('tbody tr')){
      const matchRule=rule==='all'||tr.dataset.rule===rule;
      const matchQ=!q||tr.dataset.search.includes(q);
      const visible=matchRule&&matchQ;
      tr.hidden=!visible;
      if(visible)shown++;
    }
    if(countEl)countEl.textContent=shown;
  };
  pillsEl.onclick=e=>{
    const b=e.target.closest('[data-dq-rule]');
    if(!b)return;
    dqState.rule=b.dataset.dqRule;
    for(const p of pillsEl.querySelectorAll('.dq-pill'))p.classList.toggle('on',p===b);
    apply();
  };
  searchEl.oninput=()=>{dqState.q=searchEl.value;apply()};
  apply();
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
      (colExpr?codeSnippet(colExpr,'sql'):'')+'</div>';
  }).join('');
  const techCard='<details class="box kpi-tech"><summary>Chi tiết kỹ thuật (SQL &amp; model nguồn)</summary>'+
    '<div class="kpi-tech-meta"><span><code>'+esc(ds+'.'+col)+'</code></span><span>Cột ngày: <code>'+esc(data.date)+'</code></span><span>'+source('retail','retail.py')+'</span></div>'+
    '<h3>Biểu thức SQL trên Superset</h3>'+codeSnippet(formula,'sql')+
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
  const fileIds=ids.filter(k=>nodes[k].fileGuide);
  const empty=fileIds.filter(k=>!files[nodes[k].path].trim());
  const complete=k=>nodes[k].purpose&&Array.isArray(nodes[k].inputs)&&nodes[k].steps?.length&&nodes[k].output;
  const missingGuides=ids.filter(k=>!complete(k)&&!empty.includes(k));
  const coverage=items=>items.filter(complete).length+' / '+items.length;
  const linked=new Set(edges.filter(e=>dataKinds.has(e[2])).map(e=>e[0]));
  const missing=keys.filter(k=>nodes[k].kind!=='PostgreSQL'&&!linked.has(k));
  const broken=edges.filter(([a,b])=>!nodes[a]||!nodes[b]);
  const stats=[
    ['Tệp nhúng / đã chọn',Object.keys(files).length+' / '+graph.atlas.discovered],
    ['Tệp có nội dung được giải thích',coverage(fileIds.filter(k=>!empty.includes(k)))],
    ['Tệp đánh dấu gói rỗng',empty.length],
    ['Hàm và API có giải thích',coverage(fn)],
    ['Hàm và API có hướng dẫn biên soạn',fn.filter(k=>nodes[k].authored).length+' / '+fn.length],
    ['Lớp có giải thích',coverage(ids.filter(k=>nodes[k].kind==='Lớp'))],
    ['Tệp SQL có giải thích',coverage(fileIds.filter(k=>nodes[k].path.endsWith('.sql')))],
    ['Macro có giải thích',coverage(ids.filter(k=>nodes[k].kind==='Macro'))],
    ['Lời gọi ngoài hoặc chưa phân giải',ids.reduce((s,k)=>s+(nodes[k].other?.length||0),0)],
    ['Dashboard trong cấu hình',Object.keys(bi.dashboards).length],
    ['Vị trí biểu đồ kể cả thẻ kỳ BI',Object.values(bi.dashboards).reduce((n,board)=>n+board[1].length,0)],
    ['Cạnh hỏng trong bản dựng',broken.length],
    ['Model chưa thấy nguồn đầu vào',missing.length],
    ['Tệp hoặc hàm thay đổi, thiếu mốc',stale.length],
    ['Cấu hình Superset đã đổi',outdated.length]
  ];
  return paragraph('Đo trên bản HTML tại lúc dựng. Chạy build.py rồi check.py để đối chiếu workspace. Mốc mã chỉ phát hiện thay đổi, chưa chứng nhận độ đúng của lời giải thích.')+
    '<div class="grid">'+stats.map(([name,n])=>card('<small>'+name+'</small><h2>'+n+'</h2>')).join('')+'</div>'+
    fold('Thiếu giải thích · '+missingGuides.length,missingGuides.map(k=>source(k,nodes[k].path+' · '+title(k))).join(' · '))+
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
  {id:'dim',label:'Gold Dim & Seed',color:'#0891b2'},
  {id:'fact',label:'Gold Fact',color:'#0d9488'},
  {id:'mart',label:'Gold Mart',color:'#059669'},
  {id:'ds',label:'BI Dataset',color:'#9333ea'},
  {id:'board',label:'Dashboard',color:'#7c3aed'}
];
const canvasLayerMap=Object.fromEntries(canvasLayers.map(l=>[l.id,l]));
const canvasPresets={
  gold:{label:'UML · Mô hình Gold',layers:['dim','fact','mart'],fk:false,labels:false},
  erd:{label:'UML · ERD nguồn',layers:['pg','pg_extra'],fk:true,labels:false},
  dbt:{label:'Tầng dbt',layers:['slv','dim','fact','mart'],fk:false,labels:false},
  bi:{label:'Gold → BI',layers:['dim','fact','mart','ds','board'],fk:false,labels:false},
  lakehouse:{label:'Toàn bộ Lakehouse',layers:['pg','stg','brz','slv','dim','fact','mart','board'],fk:false,labels:false}
};
const goldStarLinks=[
  // Dim <-> Dim
  ['dim_city','dim_store','city_key','association','1','0..*'],
  ['dim_city','dim_customer','city_key','association','0..1','0..*'],
  ['dim_store','dim_staff','store_key','association','0..1','0..*'],
  ['dim_product','dim_variant','product_key','composition','1','0..*'],
  // Fact <-> Fact
  ['fact_order','fact_order_item','order_id','composition','1','0..*'],
  ['fact_order','fact_shipment','order_id','association','1','0..*'],
  ['fact_order','fact_return','order_id','association','1','0..*'],
  ['fact_order_item','fact_return','order_item_id','association','1','0..*'],
  ['fact_order_item','fact_review','order_item_id','association','1','0..1'],
  // Dim <-> Fact
  ['dim_date','fact_order','order_date','association','1','0..*'],
  ['dim_customer','fact_order','customer_key','association','0..1','0..*'],
  ['dim_store','fact_order','store_key','association','0..1','0..*'],
  ['dim_city','fact_order','city_key','association','0..1','0..*'],
  ['dim_staff','fact_order','sales_staff_key','association','0..1','0..*'],
  ['dim_date','fact_order_item','order_date','association','1','0..*'],
  ['dim_variant','fact_order_item','variant_key','association','1','0..*'],
  ['dim_product','fact_order_item','product_key','association','1','0..*'],
  ['dim_store','fact_order_item','store_key','association','0..1','0..*'],
  ['dim_customer','fact_order_item','customer_key','association','0..1','0..*'],
  ['dim_date','fact_shipment','end_date','association','0..1','0..*'],
  ['dim_staff','fact_shipment','delivery_staff_key','association','0..1','0..*'],
  ['dim_city','fact_shipment','city_key','association','0..1','0..*'],
  ['dim_date','fact_return','request_date','association','1','0..*'],
  ['dim_variant','fact_return','variant_key','association','1','0..*'],
  ['dim_product','fact_return','product_key','association','1','0..*'],
  ['dim_date','fact_review','review_date','association','1','0..*'],
  ['dim_product','fact_review','product_key','association','1','0..*'],
  ['dim_customer','fact_review','customer_key','association','1','0..*'],
  ['dim_date','fact_inventory_daily','inventory_date','association','1','0..*'],
  ['dim_store','fact_inventory_daily','store_key','association','0..1','0..*'],
  ['dim_variant','fact_inventory_daily','variant_key','association','1','0..*'],
  ['dim_product','fact_inventory_daily','product_key','association','1','0..*']
];
const goldFkColsByModel=new Map();
for(const [,child,col] of goldStarLinks){
  (goldFkColsByModel.get(child)??goldFkColsByModel.set(child,new Set()).get(child)).add(col);
}
const goldGrainFallback={
  mart_inventory_current:'location_type, store_key, variant_key',
  mart_inventory_health_daily:'inventory_date, location_type, store_key, category_key'
};
function goldColType(col){
  if(/(_key|_id)$/.test(col))return 'KEY';
  if(/(_date|^date_day|^cohort_month|^event_date)$/.test(col))return 'DATE';
  if(/_at$/.test(col))return 'TIMESTAMPTZ';
  if(/_vnd$/.test(col))return 'VND';
  if(/^is_/.test(col))return 'BOOL';
  if(/(_hours|_share|_rate|^avg_|^days_of_cover|^rating)$/.test(col))return 'NUM';
  if(/(_qty|^quantity|^accepted_quantity|^items_sold|^orders|_orders$|^shipments|_shipments$|^reviews|_count$|_requests$|^variants_|^active_customers|^rating_\d+$|^year$|^quarter$|^month$|^iso_|^day_of_month$|^sla_days$|^carrier_days$|^order_hour$|^months_since_)/.test(col))return 'INT';
  return 'TEXT';
}
const isGoldMeasure=col=>/_vnd$|_qty$|^quantity$|^accepted_quantity$|_count$|_hours$|_share$|_rate$|^avg_|^orders$|_orders$|^shipments$|_shipments$|^reviews$|^rating(_\d+)?$|^items_sold$|^active_customers$|^variants_|_requests$|^days_of_cover$|^is_on_time$|^is_repeat_customer$|^rejected_reviews$/.test(col);
const umlCompositions=new Set([
  'order_items.order_id','order_status_history.order_id','cart_items.cart_id',
  'product_variants.product_id','customer_credentials.customer_id','inventory.variant_id',
  'inbound_receipt_items.receipt_id','return_items.return_id','shipment_attempts.shipment_id'
]);
function shortSqlType(def){
  const s=String(def||'').trim().toUpperCase();
  if(/^TIMESTAMP\s+WITH\s+TIME\s+ZONE\b/.test(s)||/^TIMESTAMPTZ\b/.test(s))return 'TIMESTAMPTZ';
  if(/^TIMESTAMP\b/.test(s))return 'TIMESTAMP';
  if(/^CHARACTER\s+VARYING\s*\(\d+\)|^VARCHAR\s*\(\d+\)/.test(s)){
    const m=s.match(/\(\d+\)/);
    return 'VARCHAR'+(m?m[0]:'');
  }
  if(/^BIGINT\b/.test(s))return 'BIGINT';
  if(/^INTEGER\b|^INT\b/.test(s))return 'INT';
  if(/^SMALLINT\b/.test(s))return 'SMALLINT';
  if(/^BOOLEAN\b|^BOOL\b/.test(s))return 'BOOL';
  if(/^NUMERIC\b|^DECIMAL\b/.test(s))return 'NUMERIC';
  if(/^UUID\b/.test(s))return 'UUID';
  if(/^TEXT\b/.test(s))return 'TEXT';
  if(/^DATE\b/.test(s))return 'DATE';
  if(/^JSONB\b/.test(s))return 'JSONB';
  return (s.split(/\s+/)[0]||'COL').slice(0,12);
}
function umlTableSpec(id){
  const n=nodes[id];
  if(n?.kind==='Gold'){
    if(n.path.endsWith('.csv')){
      const header=(files[n.path]||'').split(/\r?\n/)[0]||'';
      const cols=header.split(',').map(s=>s.trim()).filter(Boolean);
      const rows=cols.slice(0,9).map((col,i)=>({col,type:goldColType(col),tag:i===0?'PK':'',nullable:false}));
      return {rows,overflow:Math.max(0,cols.length-9)};
    }
    const info=catalog[id];
    if(!info||!info.columns)return {rows:[],overflow:0};
    const pkStr=(info.pk||goldGrainFallback[n.name]||'').replace(/[\[\]'"]/g,'');
    const pkCols=new Set(pkStr.split(',').map(s=>s.trim()).filter(Boolean));
    const fkCols=goldFkColsByModel.get(n.name)||new Set();
    const techCols=new Set(['_is_deleted','_deleted_at','_ingested_at','created_at','updated_at','data_origin','generation_run_id']);
    const isQuant=n.name.startsWith('fact_')||n.name.startsWith('mart_');
    const pks=[],fks=[],measures=[],regular=[],tech=[];
    for(const col of Object.keys(info.columns)){
      const isPk=pkCols.has(col),isFk=fkCols.has(col);
      if(isPk)pks.push({col,type:goldColType(col),tag:isFk?'PK,FK':'PK',nullable:false});
      else if(isFk)fks.push({col,type:goldColType(col),tag:'FK',nullable:false});
      else if(isQuant&&isGoldMeasure(col))measures.push({col,type:goldColType(col),tag:'M',nullable:false});
      else if(techCols.has(col))tech.push({col,type:goldColType(col),tag:'',nullable:true});
      else regular.push({col,type:goldColType(col),tag:'',nullable:true});
    }
    const ordered=[...pks,...fks,...measures,...regular,...tech];
    const MAX_ROWS=9;
    return {rows:ordered.slice(0,MAX_ROWS),overflow:Math.max(0,ordered.length-MAX_ROWS)};
  }
  const info=catalog[id];
  if(!info||!info.columns)return {rows:[],overflow:0};
  const pkCols=new Set((info.pk||'').split(',').map(s=>s.trim()).filter(Boolean));
  const fkCols=new Set(Object.keys(info.fk||{}));
  const auditCols=new Set(['created_at','updated_at','data_origin','generation_run_id']);
  const pks=[],fks=[],regular=[],audit=[];
  for(const [col,def] of Object.entries(info.columns)){
    const isPk=pkCols.has(col),isFk=fkCols.has(col);
    const tag=isPk&&isFk?'PK,FK':isPk?'PK':isFk?'FK':'';
    const row={col,type:shortSqlType(def),tag,nullable:!/\bNOT NULL\b/i.test(def)};
    if(isPk)pks.push(row);
    else if(isFk)fks.push(row);
    else if(auditCols.has(col))audit.push(row);
    else regular.push(row);
  }
  const ordered=[...pks,...fks,...regular,...audit];
  const MAX_ROWS=10;
  return {rows:ordered.slice(0,MAX_ROWS),overflow:Math.max(0,ordered.length-MAX_ROWS)};
}
function umlBoxHeight(id){
  const {rows,overflow}=umlTableSpec(id);
  return 46+10+rows.length*20+(overflow>0?20:0);
}
const goldDomains=[
  {id:'star',label:'Lược đồ sao (Dim & Fact)',tables:['dim_date','dim_city','dim_store','dim_customer','dim_staff','dim_product','dim_variant','fact_order','fact_order_item','fact_shipment','fact_return','fact_review','fact_inventory_daily']},
  {id:'sales',label:'Bán hàng & Khách',tables:['dim_city','dim_store','dim_customer','dim_staff','dim_product','fact_order','fact_order_item','fact_return','mart_sales_daily','mart_product_sales_daily','mart_orders_daily','mart_pos_hourly','mart_cancellations_daily','mart_coupon_daily','mart_customer_value','mart_customer_cohort_monthly']},
  {id:'ops',label:'Kho, Giao vận & Đổi trả',tables:['dim_city','dim_store','dim_staff','dim_product','dim_variant','fact_order','fact_inventory_daily','fact_shipment','fact_return','fact_review','mart_inventory_current','mart_inventory_health_daily','mart_delivery_daily','mart_fulfilment_backlog_daily','mart_returns_daily','mart_reviews_daily']},
  {id:'all',label:'Toàn bộ Gold (29)',tables:null}
];
const erdDomains=[
  {id:'sales',label:'Bán hàng & Đơn',tables:['customers','carts','cart_items','orders','order_items','order_status_history','payments','coupons','coupon_redemptions','stores','cities']},
  {id:'stock',label:'Sản phẩm & Kho',tables:['categories','products','product_variants','cities','stores','inventory','store_inventory','inbound_receipts','inbound_receipt_items','inventory_transactions']},
  {id:'aftersales',label:'Giao vận & Hậu mãi',tables:['orders','order_items','payments','cities','delivery_staff','shipments','shipment_attempts','return_requests','return_items','refunds','product_reviews']},
  {id:'customer',label:'Khách hàng & KM',tables:['customers','customer_credentials','cities','stores','carts','cart_items','wishlist_items','orders','coupons','coupon_redemptions','product_reviews']},
  {id:'all',label:'Tất cả (28)',tables:null}
];
const canvasState={
  preset:'gold',
  layers:new Set(canvasPresets.gold.layers),
  goldDomain:'star',
  erdDomain:'sales',
  hovered:null,
  showFk:false,
  showLabels:false,
  isolate:false,
  selected:null,
  wide:false,
  panelWidth:null,
  positions:{},
  tx:40,ty:68,scale:0.85,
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
  if(n.kind==='Gold')return n.name.startsWith('mart_')?'mart':n.name.startsWith('fact_')?'fact':'dim';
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

  // Extract single-column UNIQUE constraints/indexes from DDL so UML end multiplicities are exact.
  const ddl=files['database/schema.sql']||'';
  const uniqueCols=new Set();
  for(const m of ddl.matchAll(/CREATE\s+UNIQUE\s+INDEX\s+\w+\s+ON\s+(\w+)\s*\(\s*(\w+)\s*\)/gi)){
    uniqueCols.add(m[1]+'.'+m[2]);
  }
  for(const m of ddl.matchAll(/^CREATE\s+TABLE\s+(\w+)\s*\(([\s\S]*?)^\);/gm)){
    for(const u of m[2].matchAll(/UNIQUE\s*\(\s*(\w+)\s*\)/gi)){
      uniqueCols.add(m[1]+'.'+u[1]);
    }
  }
  // Keep every FK column as a distinct UML relationship (parent -> child), including self-associations.
  const fkEdges=[];
  for(const k of keys){
    if(nodes[k]?.kind!=='PostgreSQL')continue;
    const tName=k.slice(9);
    const pkList=(catalog[k]?.pk||'').split(',').map(s=>s.trim()).filter(Boolean);
    for(const [col,[parent]] of Object.entries(catalog[k]?.fk||{})){
      const from='postgres.'+parent;
      if(!seen.has(from))continue;
      const def=catalog[k]?.columns?.[col]||'';
      const notNull=/\bNOT NULL\b/i.test(def);
      const isSinglePk=pkList.length===1&&pkList[0]===col;
      const isUnique=isSinglePk||uniqueCols.has(tName+'.'+col);
      const parentMult=notNull?'1':'0..1';
      const childMult=isUnique?'0..1':'0..*';
      const relType=umlCompositions.has(tName+'.'+col)?'composition':'association';
      fkEdges.push({from,to:k,kind:col,fk:true,self:from===k,relType,parentMult,childMult});
    }
  }
  // Build Gold Star-Schema UML relationships (associations, compositions, and «derive»/«seed» dependencies).
  const goldId=name=>seen.has(gold(name))?gold(name):'dbt/seeds/'+name+'.csv';
  const goldUmlEdges=[];
  const goldPairSeen=new Set();
  for(const [parentName,childName,col,relType,parentMult,childMult] of goldStarLinks){
    const from=goldId(parentName),to=goldId(childName);
    if(!seen.has(from)||!seen.has(to))continue;
    goldPairSeen.add(from+'->'+to);
    goldUmlEdges.push({from,to,kind:col,fk:false,goldRel:true,self:false,relType,parentMult,childMult});
  }
  for(const e of flowEdges){
    const fn=nodes[e.from],tn=nodes[e.to];
    if(!fn||!tn||fn.kind!=='Gold'||tn.kind!=='Gold')continue;
    const isSeed=fn.path.endsWith('.csv');
    const isMart=tn.name.startsWith('mart_');
    const isShipRev=fn.name==='fact_shipment'&&tn.name==='fact_review';
    if(!isMart&&!isSeed&&!isShipRev)continue;
    const sig=e.from+'->'+e.to;
    if(goldPairSeen.has(sig))continue;
    goldPairSeen.add(sig);
    goldUmlEdges.push({from:e.from,to:e.to,kind:isSeed?'«seed»':'«derive»',fk:false,goldRel:true,self:false,relType:'dependency',parentMult:'',childMult:''});
  }
  return {allNodes,nodeMap:Object.fromEntries(allNodes.map(n=>[n.id,n])),flowEdges,fkEdges,goldUmlEdges};
}
function activeCanvasGraph(model){
  let visible=new Set(model.allNodes.filter(n=>canvasState.layers.has(n.layer)).map(n=>n.id));
  if(canvasState.preset==='erd'&&canvasState.erdDomain!=='all'){
    const dom=erdDomains.find(d=>d.id===canvasState.erdDomain);
    if(dom&&dom.tables){
      visible=new Set(dom.tables.map(t=>'postgres.'+t).filter(id=>visible.has(id)));
    }
  }else if(canvasState.preset==='gold'){
    const goldId=name=>model.nodeMap[gold(name)]?gold(name):'dbt/seeds/'+name+'.csv';
    if(canvasState.goldDomain!=='all'){
      const dom=goldDomains.find(d=>d.id===canvasState.goldDomain);
      if(dom&&dom.tables){
        visible=new Set(dom.tables.map(goldId).filter(id=>visible.has(id)));
      }
    }
    let goldEdges=model.goldUmlEdges.filter(e=>visible.has(e.from)&&visible.has(e.to));
    let keep=visible;
    if(canvasState.isolate&&canvasState.selected&&visible.has(canvasState.selected)){
      const {up,down}=canvasLineage(canvasState.selected,goldEdges);
      keep=new Set([canvasState.selected,...up,...down]);
    }
    return {
      nodesList:model.allNodes.filter(n=>keep.has(n.id)),
      edgesList:goldEdges.filter(e=>keep.has(e.from)&&keep.has(e.to))
    };
  }
  const outAll=new Map();
  for(const e of model.flowEdges){
    (outAll.get(e.from)??outAll.set(e.from,[]).get(e.from)).push(e);
  }
  // Bridge across hidden intermediate layers so Mart -> Dashboard or PG -> Silver stays connected.
  const activeEdges=[];
  const edgeSeen=new Set();
  const pushEdge=(from,to,kind,fk=false,extra=null)=>{
    if(!fk&&from===to)return;
    const sig=from+'->'+to+(fk?'|fk|'+kind:'');
    if(edgeSeen.has(sig))return;
    edgeSeen.add(sig);
    activeEdges.push(extra?{from,to,kind,fk,...extra}:{from,to,kind,fk});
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
      if(visible.has(e.from)&&visible.has(e.to)){
        pushEdge(e.from,e.to,e.kind,true,{self:e.self,relType:e.relType,parentMult:e.parentMult,childMult:e.childMult});
      }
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
  const W=214,H=66,COL_GAP=210,ROW_GAP=30;
  const orderColumnsSugiyama=(columns,useFk)=>{
    if(columns.length<2)return;
    const colOf=new Map();
    columns.forEach((col,ci)=>col.items.forEach(n=>colOf.set(n.id,ci)));
    const prevNbr=new Map(),nextNbr=new Map();
    const link=(a,b)=>{
      const ca=colOf.get(a),cb=colOf.get(b);
      if(ca===undefined||cb===undefined||ca===cb)return;
      if(ca<cb){
        (nextNbr.get(a)??nextNbr.set(a,[]).get(a)).push(b);
        (prevNbr.get(b)??prevNbr.set(b,[]).get(b)).push(a);
      }else{
        (prevNbr.get(a)??prevNbr.set(a,[]).get(a)).push(b);
        (nextNbr.get(b)??nextNbr.set(b,[]).get(b)).push(a);
      }
    };
    const filtered=edgesList.filter(e=>useFk?e.fk:!e.fk);
    const active=filtered.length?filtered:edgesList;
    for(const e of active)link(e.from,e.to);

    const normY=new Map();
    const syncColNorm=ci=>{
      const items=columns[ci].items;
      const denom=Math.max(1,items.length);
      items.forEach((n,i)=>normY.set(n.id,(i+0.5)/denom));
    };
    for(let ci=0;ci<columns.length;ci++){
      columns[ci].items.sort((a,b)=>a.label.localeCompare(b.label));
      syncColNorm(ci);
    }
    const meanPos=(id,nbrMap)=>{
      const ns=nbrMap.get(id);
      if(!ns||!ns.length)return normY.get(id);
      let sum=0;
      for(const nb of ns)sum+=normY.get(nb);
      return sum/ns.length;
    };
    for(let pass=0;pass<6;pass++){
      if(pass%2===0){
        for(let c=1;c<columns.length;c++){
          const scores=new Map(columns[c].items.map(n=>[n.id,meanPos(n.id,prevNbr)]));
          columns[c].items.sort((a,b)=>(scores.get(a.id)-scores.get(b.id))||a.label.localeCompare(b.label));
          syncColNorm(c);
        }
      }else{
        for(let c=columns.length-2;c>=0;c--){
          const scores=new Map(columns[c].items.map(n=>[n.id,meanPos(n.id,nextNbr)]));
          columns[c].items.sort((a,b)=>(scores.get(a.id)-scores.get(b.id))||a.label.localeCompare(b.label));
          syncColNorm(c);
        }
      }
    }
  };
  const centerColumns=(columns)=>{
    const maxCount=Math.max(1,...columns.map(c=>c.items.length));
    const maxHeight=maxCount*H+(maxCount-1)*ROW_GAP;
    const lanes=[];
    for(const col of columns){
      const height=col.items.length*H+(col.items.length-1)*ROW_GAP;
      const offsetY=Math.round((maxHeight-height)/2);
      lanes.push({x:col.x,label:col.label,color:col.color,offsetY});
      col.items.forEach((n,i)=>{
        const y=offsetY+i*(H+ROW_GAP);
        if(reset||!canvasState.positions[n.id])canvasState.positions[n.id]={x:col.x,y};
      });
    }
    return {lanes,W,H};
  };
  if(canvasState.preset==='gold'){
    const UW=248,UCOL_GAP=165,UROW_GAP=42;
    const heights=new Map(nodesList.map(n=>[n.id,umlBoxHeight(n.id)]));
    let columns=[];
    if(canvasState.goldDomain==='star'){
      const colDefs=[
        ['dim_date','dim_city','dim_store','dim_customer','dim_staff'],
        ['fact_order','fact_inventory_daily'],
        ['fact_order_item','fact_shipment','fact_return','fact_review'],
        ['dim_product','dim_variant']
      ];
      columns=colDefs.map(names=>{
        const set=new Set(names);
        return {items:nodesList.filter(n=>set.has(n.label))};
      }).filter(col=>col.items.length>0);
    }else{
      const seeds=nodesList.filter(n=>nodes[n.id]?.path.endsWith('.csv'));
      const dims=nodesList.filter(n=>n.layer==='dim'&&!nodes[n.id]?.path.endsWith('.csv'));
      const facts=nodesList.filter(n=>n.layer==='fact');
      const marts=nodesList.filter(n=>n.layer==='mart');
      columns=[seeds,dims,facts,marts].filter(arr=>arr.length>0).map(items=>({items}));
    }
    orderColumnsSugiyama(columns,false);
    const colHeights=columns.map(col=>col.items.reduce((s,n)=>s+heights.get(n.id),0)+Math.max(0,col.items.length-1)*UROW_GAP);
    const maxHeight=Math.max(1,...colHeights);
    columns.forEach((col,ci)=>{
      const x=ci*(UW+UCOL_GAP);
      let y=Math.round((maxHeight-colHeights[ci])/2);
      for(const n of col.items){
        if(reset||!canvasState.positions[n.id])canvasState.positions[n.id]={x,y};
        y+=heights.get(n.id)+UROW_GAP;
      }
    });
    return {lanes:[],W:UW,H:140,heights,isUml:true,umlKind:'gold'};
  }
  if(canvasState.preset==='erd'&&canvasState.showFk){
    const UW=248,UCOL_GAP=165,UROW_GAP=42;
    const heights=new Map(nodesList.map(n=>[n.id,umlBoxHeight(n.id)]));
    const idSet=new Set(nodesList.map(n=>n.id));
    const parents=new Map(nodesList.map(n=>[n.id,[]]));
    for(const e of edgesList){
      if(e.fk&&!e.self&&idSet.has(e.from)&&idSet.has(e.to)&&e.from!==e.to)parents.get(e.to).push(e.from);
    }
    const depthCache=new Map();
    const getDepth=(id,visiting=new Set())=>{
      if(depthCache.has(id))return depthCache.get(id);
      if(visiting.has(id))return 0;
      visiting.add(id);
      const ps=parents.get(id)||[];
      const d=ps.length?1+Math.max(...ps.map(p=>getDepth(p,visiting))):0;
      visiting.delete(id);
      depthCache.set(id,d);
      return d;
    };
    const byDepth=new Map();
    for(const n of nodesList){
      const d=getDepth(n.id);
      (byDepth.get(d)??byDepth.set(d,[]).get(d)).push(n);
    }
    const depths=[...byDepth.keys()].sort((a,b)=>a-b);
    const columns=depths.map(d=>({items:byDepth.get(d)}));
    const targetMaxCols=nodesList.length<=16?4:5;
    while(columns.length>targetMaxCols){
      let minIdx=0;
      for(let i=1;i<columns.length;i++){
        if(columns[i].items.length<columns[minIdx].items.length)minIdx=i;
      }
      const leftLen=minIdx>0?columns[minIdx-1].items.length:Infinity;
      const rightLen=minIdx<columns.length-1?columns[minIdx+1].items.length:Infinity;
      if(leftLen<=rightLen){
        columns[minIdx-1].items.push(...columns[minIdx].items);
      }else{
        columns[minIdx+1].items.unshift(...columns[minIdx].items);
      }
      columns.splice(minIdx,1);
    }
    orderColumnsSugiyama(columns,true);
    const colHeights=columns.map(col=>col.items.reduce((s,n)=>s+heights.get(n.id),0)+Math.max(0,col.items.length-1)*UROW_GAP);
    const maxHeight=Math.max(1,...colHeights);
    columns.forEach((col,ci)=>{
      const x=ci*(UW+UCOL_GAP);
      let y=Math.round((maxHeight-colHeights[ci])/2);
      for(const n of col.items){
        if(reset||!canvasState.positions[n.id])canvasState.positions[n.id]={x,y};
        y+=heights.get(n.id)+UROW_GAP;
      }
    });
    return {lanes:[],W:UW,H:140,heights,isUml:true,umlKind:'erd'};
  }
  const order=['pg','pg_extra','stg','brz','slv','dim','fact','mart','ds','board'];
  const byLayer=new Map();
  for(const n of nodesList)(byLayer.get(n.layer)??byLayer.set(n.layer,[]).get(n.layer)).push(n);
  const activeOrder=order.filter(l=>byLayer.has(l));
  const columns=activeOrder.map((layerId,colIdx)=>({
    x:colIdx*(W+COL_GAP),
    label:canvasLayerMap[layerId].label+' ('+byLayer.get(layerId).length+')',
    color:canvasLayerMap[layerId].color,
    items:byLayer.get(layerId)
  }));
  orderColumnsSugiyama(columns,false);
  return {...centerColumns(columns),heights:null,isUml:false};
}
function orthoPath(pts,radius=7){
  const clean=[];
  for(const pt of pts){
    if(clean.length&&Math.hypot(pt[0]-clean[clean.length-1][0],pt[1]-clean[clean.length-1][1])<0.5)continue;
    while(clean.length>=2){
      const a=clean[clean.length-2],b=clean[clean.length-1];
      const sameX=Math.abs(a[0]-b[0])<0.5&&Math.abs(b[0]-pt[0])<0.5;
      const sameY=Math.abs(a[1]-b[1])<0.5&&Math.abs(b[1]-pt[1])<0.5;
      if(sameX||sameY)clean.pop();
      else break;
    }
    clean.push(pt);
  }
  if(clean.length<2)return '';
  const f=v=>Math.round(v*10)/10;
  let d='M'+f(clean[0][0])+' '+f(clean[0][1]);
  for(let i=1;i<clean.length-1;i++){
    const a=clean[i-1],b=clean[i],c=clean[i+1];
    const l1=Math.hypot(b[0]-a[0],b[1]-a[1]),l2=Math.hypot(c[0]-b[0],c[1]-b[1]);
    const r=Math.min(radius,l1/2,l2/2);
    if(r<1){d+=' L'+f(b[0])+' '+f(b[1]);continue}
    const p1x=b[0]-(b[0]-a[0])/l1*r,p1y=b[1]-(b[1]-a[1])/l1*r;
    const p2x=b[0]+(c[0]-b[0])/l2*r,p2y=b[1]+(c[1]-b[1])/l2*r;
    d+=' L'+f(p1x)+' '+f(p1y)+' Q'+f(b[0])+' '+f(b[1])+' '+f(p2x)+' '+f(p2y);
  }
  const last=clean[clean.length-1];
  return d+' L'+f(last[0])+' '+f(last[1]);
}
function computeUmlEdges(edgesList,positions,nodesList,W,heights){
  const hOf=id=>heights?.get(id)||140;
  const boxes=[];
  let minX=Infinity,minY=Infinity,maxX=-Infinity,maxY=-Infinity;
  let minNodeX=Infinity;
  const expand=(x,y)=>{
    if(x<minX)minX=x;if(x>maxX)maxX=x;
    if(y<minY)minY=y;if(y>maxY)maxY=y;
  };
  for(const n of nodesList){
    const p=positions[n.id];
    if(!p)continue;
    const h=hOf(n.id);
    if(p.x<minNodeX)minNodeX=p.x;
    expand(p.x,p.y);expand(p.x+W,p.y+h);
    boxes.push({id:n.id,x1:p.x-10,y1:p.y-10,x2:p.x+W+10,y2:p.y+h+10});
  }
  const geoms=new Map();
  const rightPorts=new Map(),leftPorts=new Map();
  const addPort=(map,id,entry)=>{(map.get(id)??map.set(id,[]).get(id)).push(entry)};
  const infos=[];
  for(const e of edgesList){
    const a=positions[e.from],b=positions[e.to];
    if(!a||!b)continue;
    if(e.self||e.from===e.to){
      const xR=a.x+W,yOut=a.y+20,yTop=a.y-26,xIn=a.x+W-38,xLoop=xR+38;
      const d=orthoPath([[xR,yOut],[xLoop,yOut],[xLoop,yTop],[xIn,yTop],[xIn,a.y]],6);
      const m1={x:xR+14,y:yOut-8,anchor:'start',text:e.parentMult||'0..1'};
      const m2={x:xIn-6,y:a.y-8,anchor:'end',text:e.childMult||'0..*'};
      const mx=xR+2,my=yTop-12;
      expand(xLoop+14,yTop-22);expand(xIn-32,yTop-22);
      geoms.set(e,{d,mx,my,m1,m2});
      continue;
    }
    const dx=b.x-a.x;
    const sameCol=Math.abs(dx)<W*0.55;
    let fromSide,toSide;
    if(sameCol){
      const useLeft=Math.abs(a.x-minNodeX)<10;
      fromSide=useLeft?'left':'right';
      toSide=fromSide;
    }else if(dx>=0){fromSide='right';toSide='left'}
    else{fromSide='left';toSide='right'}
    const ha=hOf(e.from),hb=hOf(e.to);
    const info={e,a,b,ha,hb,sameCol,fromSide,toSide,y1:a.y+ha/2,y2:b.y+hb/2};
    infos.push(info);
    addPort(fromSide==='right'?rightPorts:leftPorts,e.from,{info,end:'from',py:b.y+hb/2,px:b.x,kind:e.kind||''});
    addPort(toSide==='right'?rightPorts:leftPorts,e.to,{info,end:'to',py:a.y+ha/2,px:a.x,kind:e.kind||''});
  }
  const assignPorts=portMap=>{
    for(const [id,list] of portMap){
      const p=positions[id];
      if(!p)continue;
      const h=hOf(id);
      list.sort((u,v)=>(u.py-v.py)||(u.px-v.px)||u.kind.localeCompare(v.kind));
      const yMin=h<90?p.y+18:p.y+52;
      const yMax=Math.max(yMin,p.y+h-14);
      const cnt=list.length;
      list.forEach((item,i)=>{
        const y=cnt===1?Math.min(p.y+h/2,yMin+(yMax-yMin)/2):yMin+(i/(cnt-1))*(yMax-yMin);
        if(item.end==='from')item.info.y1=y;
        else item.info.y2=y;
      });
    }
  };
  assignPorts(rightPorts);
  assignPorts(leftPorts);

  const clearCross=[];
  const sameColGroups=new Map();
  const skipCorridors=new Map();
  const multBoxes=[];
  const placeMult=(x,y,anchor,text)=>{
    const w=Math.max(12,String(text||'').length*6.8);
    const bx=anchor==='start'?x:anchor==='end'?x-w:x-w/2;
    const item={x,y,anchor,text,bx,hw:w/2+2,hh:7};
    multBoxes.push(item);
    return item;
  };
  const makeMults=(info,x1,y1,x2,y2)=>{
    const {e,fromSide,toSide}=info;
    if(e.relType==='dependency'||(!e.parentMult&&!e.childMult))return {m1:null,m2:null};
    const dx1=(fromSide==='right'?1:-1)*(e.relType==='composition'?22:10);
    const dx2=(toSide==='right'?1:-1)*10;
    const m1=placeMult(x1+dx1,y1-7,fromSide==='right'?'start':'end',e.parentMult||'');
    const m2=placeMult(x2+dx2,y2-7,toSide==='right'?'start':'end',e.childMult||'');
    expand(m1.x+(m1.anchor==='end'?-28:28),m1.y-10);
    expand(m2.x+(m2.anchor==='end'?-28:28),m2.y-10);
    return {m1,m2};
  };

  for(const info of infos){
    const {e,a,b,sameCol,fromSide,toSide,y1,y2}=info;
    const x1=fromSide==='right'?a.x+W:a.x;
    const x2=toSide==='right'?b.x+W:b.x;
    info.x1=x1;info.x2=x2;
    if(sameCol){
      const bucket=(fromSide==='left'?'L:':'R:')+Math.round(a.x/60);
      (sameColGroups.get(bucket)??sameColGroups.set(bucket,[]).get(bucket)).push(info);
      continue;
    }
    const loX=Math.min(x1,x2),hiX=Math.max(x1,x2);
    const interBoxes=boxes.filter(bx=>bx.id!==e.from&&bx.id!==e.to&&bx.x1>=loX+6&&bx.x2<=hiX-6);
    if(!interBoxes.length){
      const bucket=Math.round((x1+x2)/120);
      (clearCross[bucket]??(clearCross[bucket]=[])).push(info);
    }else{
      const minObsY=Math.min(...interBoxes.map(bx=>bx.y1));
      const maxObsY=Math.max(...interBoxes.map(bx=>bx.y2));
      const intervals=interBoxes.map(bx=>[bx.y1,bx.y2]).sort((u,v)=>u[0]-v[0]);
      const merged=[];
      for(const iv of intervals){
        if(!merged.length||iv[0]>merged[merged.length-1][1])merged.push([iv[0],iv[1]]);
        else if(iv[1]>merged[merged.length-1][1])merged[merged.length-1][1]=iv[1];
      }
      const candidates=[
        {y:minObsY-22,kind:'top'},
        {y:maxObsY+22,kind:'bot'}
      ];
      for(let k=0;k<merged.length-1;k++){
        const gap=merged[k+1][0]-merged[k][1];
        if(gap>=22)candidates.push({y:(merged[k][1]+merged[k+1][0])/2,kind:'mid'});
      }
      const midY=(y1+y2)/2;
      candidates.sort((u,v)=>Math.abs(u.y-midY)-Math.abs(v.y-midY));
      const pick=candidates[0];
      const rKey=pick.kind+':'+Math.round(pick.y/18);
      const count=skipCorridors.get(rKey)||0;
      skipCorridors.set(rKey,count+1);
      let routeY=pick.y;
      if(pick.kind==='top')routeY-=count*14;
      else if(pick.kind==='bot')routeY+=count*14;
      else if(count>0)routeY+=(count%2===1?1:-1)*Math.min(8,Math.ceil(count/2)*5);
      const dir=x2>=x1?1:-1;
      const maxStub=Math.max(24,Math.min(72,Math.abs(x2-x1)*0.2));
      const stub=Math.min(maxStub,34+(count%3)*14);
      const s1x=x1+dir*stub;
      const s2x=x2-dir*stub;
      const d=orthoPath([[x1,y1],[s1x,y1],[s1x,routeY],[s2x,routeY],[s2x,y2],[x2,y2]],7);
      const staggerX=((count%3)-1)*52;
      const mx=(s1x+s2x)/2+staggerX,my=routeY;
      const {m1,m2}=makeMults(info,x1,y1,x2,y2);
      expand(s1x,routeY);expand(s2x,routeY);expand(mx,my);
      geoms.set(e,{d,mx,my,m1,m2});
    }
  }

  for(const key of Object.keys(clearCross)){
    const list=clearCross[key];
    list.sort((u,v)=>(u.y1+u.y2)-(v.y1+v.y2));
    const cnt=list.length;
    list.forEach((info,idx)=>{
      const {e,x1,y1,x2,y2}=info;
      const loX=Math.min(x1,x2),hiX=Math.max(x1,x2);
      const pad=Math.min(42,(hiX-loX)*0.25);
      const avail=Math.max(12,(hiX-loX)-pad*2);
      const midX=loX+pad+((idx+0.5)/cnt)*avail;
      const d=orthoPath([[x1,y1],[midX,y1],[midX,y2],[x2,y2]],7);
      const mx=midX;
      const my=Math.abs(y2-y1)>32?(y1+y2)/2+((idx%3)-1)*14:y1;
      const {m1,m2}=makeMults(info,x1,y1,x2,y2);
      expand(midX,y1);expand(midX,y2);expand(mx,my);
      geoms.set(e,{d,mx,my,m1,m2});
    });
  }

  for(const list of sameColGroups.values()){
    list.sort((u,v)=>Math.abs(u.y2-u.y1)-Math.abs(v.y2-v.y1));
    list.forEach((info,idx)=>{
      const {e,fromSide,x1,y1,x2,y2}=info;
      const trackX=fromSide==='left'?Math.min(x1,x2)-36-idx*22:Math.max(x1,x2)+36+idx*22;
      const d=orthoPath([[x1,y1],[trackX,y1],[trackX,y2],[x2,y2]],7);
      const mx=trackX,my=(y1+y2)/2;
      const {m1,m2}=makeMults(info,x1,y1,x2,y2);
      expand(trackX,y1);expand(trackX,y2);expand(mx,my);
      geoms.set(e,{d,mx,my,m1,m2});
    });
  }

  // Separate any colliding multiplicity labels cleanly.
  if(multBoxes.length>1){
    const boxesForSep=multBoxes.map(m=>({ref:m,x:m.bx+m.hw-2,y:m.y-4,hw:m.hw,hh:m.hh}));
    resolveLabelBoxes(boxesForSep);
    for(const b of boxesForSep)b.ref.y=b.y+4;
  }

  return {geoms,bounds:Number.isFinite(minX)?{minX,minY,maxX,maxY}:null};
}
function computeCanvasEdges(edgesList,positions,nodesList,W,H){
  const boxes=[];
  let minX=Infinity,minY=Infinity,maxX=-Infinity,maxY=-Infinity;
  const expand=(x,y)=>{
    if(x<minX)minX=x;if(x>maxX)maxX=x;
    if(y<minY)minY=y;if(y>maxY)maxY=y;
  };
  for(const n of nodesList){
    const p=positions[n.id];
    if(!p)continue;
    expand(p.x,p.y);expand(p.x+W,p.y+H);
    boxes.push({id:n.id,x1:p.x-8,y1:p.y-8,x2:p.x+W+8,y2:p.y+H+8});
  }
  const rightPorts=new Map(),leftPorts=new Map();
  const addPort=(map,id,entry)=>{(map.get(id)??map.set(id,[]).get(id)).push(entry)};
  const infos=[];
  for(const e of edgesList){
    const a=positions[e.from],b=positions[e.to];
    if(!a||!b)continue;
    const dx=b.x-a.x;
    const sameCol=Math.abs(dx)<W*0.55;
    let fromSide,toSide;
    if(sameCol){fromSide='right';toSide='right'}
    else if(dx>=0){fromSide='right';toSide='left'}
    else{fromSide='left';toSide='right'}
    const info={e,a,b,sameCol,fromSide,toSide,y1:a.y+H/2,y2:b.y+H/2};
    infos.push(info);
    addPort(fromSide==='right'?rightPorts:leftPorts,e.from,{info,end:'from',py:b.y+H/2,px:b.x});
    addPort(toSide==='right'?rightPorts:leftPorts,e.to,{info,end:'to',py:a.y+H/2,px:a.x});
  }
  const assignPorts=portMap=>{
    for(const [id,list] of portMap){
      const p=positions[id];
      if(!p)continue;
      list.sort((u,v)=>(u.py-v.py)||(u.px-v.px));
      const cnt=list.length;
      list.forEach((item,i)=>{
        const y=cnt===1?p.y+H/2:p.y+12+(i/(cnt-1))*(H-24);
        if(item.end==='from')item.info.y1=y;
        else item.info.y2=y;
      });
    }
  };
  assignPorts(rightPorts);
  assignPorts(leftPorts);

  const geoms=new Map();
  const clearCross=[];
  const sameColGroups=new Map();
  const skipCorridors=new Map();

  for(const info of infos){
    const {e,a,b,sameCol,fromSide,toSide,y1,y2}=info;
    const x1=fromSide==='right'?a.x+W:a.x;
    const x2=toSide==='right'?b.x+W:b.x;
    info.x1=x1;info.x2=x2;
    if(sameCol){
      const bucket=Math.round(a.x/60);
      (sameColGroups.get(bucket)??sameColGroups.set(bucket,[]).get(bucket)).push(info);
      continue;
    }
    const loX=Math.min(x1,x2),hiX=Math.max(x1,x2);
    const interBoxes=boxes.filter(bx=>bx.id!==e.from&&bx.id!==e.to&&bx.x1>=loX+6&&bx.x2<=hiX-6);
    const hitsBox=bx=>{
      const t1=(bx.x1-x1)/(x2-x1),t2=(bx.x2-x1)/(x2-x1);
      const ya=y1+(y2-y1)*Math.max(0,Math.min(1,t1));
      const yb=y1+(y2-y1)*Math.max(0,Math.min(1,t2));
      return Math.max(ya,yb)>=bx.y1&&Math.min(ya,yb)<=bx.y2;
    };
    if(!interBoxes.length||!interBoxes.some(hitsBox)){
      const bucket=Math.round((x1+x2)/120);
      (clearCross[bucket]??(clearCross[bucket]=[])).push(info);
    }else{
      const minObsY=Math.min(...interBoxes.map(bx=>bx.y1));
      const maxObsY=Math.max(...interBoxes.map(bx=>bx.y2));
      const intervals=interBoxes.map(bx=>[bx.y1,bx.y2]).sort((u,v)=>u[0]-v[0]);
      const merged=[];
      for(const iv of intervals){
        if(!merged.length||iv[0]>merged[merged.length-1][1])merged.push([iv[0],iv[1]]);
        else if(iv[1]>merged[merged.length-1][1])merged[merged.length-1][1]=iv[1];
      }
      const candidates=[
        {y:minObsY-18,kind:'top'},
        {y:maxObsY+18,kind:'bot'}
      ];
      for(let k=0;k<merged.length-1;k++){
        const gap=merged[k+1][0]-merged[k][1];
        if(gap>=16)candidates.push({y:(merged[k][1]+merged[k+1][0])/2,kind:'mid'});
      }
      const midY=(y1+y2)/2;
      candidates.sort((u,v)=>Math.abs(u.y-midY)-Math.abs(v.y-midY));
      const pick=candidates[0];
      const rKey=pick.kind+':'+Math.round(pick.y/16);
      const count=skipCorridors.get(rKey)||0;
      skipCorridors.set(rKey,count+1);
      let routeY=pick.y;
      if(pick.kind==='top')routeY-=count*10;
      else if(pick.kind==='bot')routeY+=count*10;
      else if(count>0)routeY+=(count%2===1?1:-1)*Math.min(6,Math.ceil(count/2)*4);
      const dir=x2>=x1?1:-1;
      const r=Math.min(34,Math.abs(x2-x1)*0.14);
      const sx=x1+dir*2*r,ex=x2-dir*2*r;
      const d='M'+x1+' '+y1+' C'+(x1+dir*r)+' '+y1+' '+(x1+dir*r)+' '+routeY+' '+sx+' '+routeY+
        ' L'+ex+' '+routeY+' C'+(x2-dir*r)+' '+routeY+' '+(x2-dir*r)+' '+y2+' '+x2+' '+y2;
      const staggerX=((count%3)-1)*46;
      const mx=(x1+x2)/2+staggerX,my=routeY;
      expand(x1,routeY);expand(x2,routeY);expand(mx,my);
      geoms.set(e,{d,mx,my});
    }
  }

  const tCycle=[0.42,0.50,0.58];
  for(const key of Object.keys(clearCross)){
    const list=clearCross[key];
    list.sort((u,v)=>(u.y1+u.y2)-(v.y1+v.y2));
    const cnt=list.length;
    list.forEach((info,idx)=>{
      const {e,x1,y1,x2,y2}=info;
      const forward=x2>=x1;
      const laneShift=cnt>1?((idx/(cnt-1))-0.5)*48:0;
      const span=Math.abs(x2-x1);
      const bend=Math.max(48,Math.min(180,span*0.48));
      const c1x=forward?Math.min(x2-12,x1+bend+laneShift):Math.max(x2+12,x1-bend-laneShift);
      const c2x=forward?Math.max(x1+12,x2-bend+laneShift):Math.min(x1-12,x2+bend-laneShift);
      const d='M'+x1+' '+y1+' C'+c1x+' '+y1+' '+c2x+' '+y2+' '+x2+' '+y2;
      const t=tCycle[idx%tCycle.length],mt=1-t;
      const mx=mt*mt*mt*x1+3*mt*mt*t*c1x+3*mt*t*t*c2x+t*t*t*x2;
      const my=mt*mt*mt*y1+3*mt*mt*t*y1+3*mt*t*t*y2+t*t*t*y2;
      expand(c1x,y1);expand(c2x,y2);expand(mx,my);
      geoms.set(e,{d,mx,my});
    });
  }

  for(const list of sameColGroups.values()){
    list.sort((u,v)=>Math.abs(u.y2-u.y1)-Math.abs(v.y2-v.y1));
    list.forEach((info,idx)=>{
      const {e,x1,y1,x2,y2}=info;
      const arc=44+Math.min(72,Math.abs(y2-y1)*0.14)+idx*16;
      const ctrlX=Math.max(x1,x2)+arc;
      const d='M'+x1+' '+y1+' C'+ctrlX+' '+y1+' '+ctrlX+' '+y2+' '+x2+' '+y2;
      const mx=0.125*x1+0.75*ctrlX+0.125*x2;
      const my=0.5*(y1+y2);
      expand(ctrlX,y1);expand(ctrlX,y2);expand(mx,my);
      geoms.set(e,{d,mx,my});
    });
  }

  return {geoms,bounds:Number.isFinite(minX)?{minX,minY,maxX,maxY}:null};
}
function resolveLabelBoxes(boxes){
  if(boxes.length<2)return;
  boxes.sort((a,b)=>(a.y-b.y)||(a.x-b.x));
  for(let pass=0;pass<24;pass++){
    let moved=false;
    for(let i=0;i<boxes.length;i++){
      const a=boxes[i];
      for(let j=i+1;j<boxes.length;j++){
        const b=boxes[j];
        if(b.y-a.y>=a.hh+b.hh)break;
        if(Math.abs(a.x-b.x)<a.hw+b.hw){
          const overlap=(a.hh+b.hh)-Math.abs(b.y-a.y);
          if(overlap>0){
            const shift=overlap/2+1;
            if(a.y<=b.y){a.y-=shift;b.y+=shift}
            else{a.y+=shift;b.y-=shift}
            moved=true;
          }
        }
      }
    }
    if(!moved)break;
    boxes.sort((a,b)=>(a.y-b.y)||(a.x-b.x));
  }
}
function canvasEdgeGeom(a,b,W,H){
  const dx=b.x-a.x;
  let x1,y1,x2,y2,c1x,c1y,c2x,c2y;
  if(Math.abs(dx)>=W*0.55){
    const forward=dx>=0;
    x1=forward?a.x+W:a.x;
    y1=a.y+H/2;
    x2=forward?b.x:b.x+W;
    y2=b.y+H/2;
    const bend=Math.max(48,Math.min(180,Math.abs(x2-x1)*0.48));
    c1x=forward?x1+bend:x1-bend;c1y=y1;
    c2x=forward?x2-bend:x2+bend;c2y=y2;
  }else{
    // Route intra-column edges cleanly around the right side so cards never obscure them.
    const dist=Math.hypot(dx,b.y-a.y);
    const arc=Math.max(46,Math.min(130,40+dist*0.18));
    x1=a.x+W;y1=a.y+H/2;
    x2=b.x+W;y2=b.y+H/2;
    const ctrlX=Math.max(x1,x2)+arc;
    c1x=ctrlX;c1y=y1;
    c2x=ctrlX;c2y=y2;
  }
  const mx=0.125*x1+0.375*c1x+0.375*c2x+0.125*x2;
  const my=0.125*y1+0.375*c1y+0.375*c2y+0.125*y2;
  return {d:'M'+x1+' '+y1+' C'+c1x+' '+c1y+' '+c2x+' '+c2y+' '+x2+' '+y2,mx,my};
}
const canvasEdgePath=(a,b,W,H)=>canvasEdgeGeom(a,b,W,H).d;
function syncSvgViewport(svgEl,positions,idsList,W,H,extraBounds=null,heights=null){
  if(!svgEl||!idsList.length)return;
  let minX=Infinity,minY=Infinity,maxX=-Infinity,maxY=-Infinity;
  for(const id of idsList){
    const p=positions[id];
    if(!p)continue;
    const h=heights?.get(id)||H;
    minX=Math.min(minX,p.x);minY=Math.min(minY,p.y);
    maxX=Math.max(maxX,p.x+W);maxY=Math.max(maxY,p.y+h);
  }
  if(extraBounds){
    minX=Math.min(minX,extraBounds.minX);minY=Math.min(minY,extraBounds.minY);
    maxX=Math.max(maxX,extraBounds.maxX);maxY=Math.max(maxY,extraBounds.maxY);
  }
  if(!Number.isFinite(minX))return;
  const pad=240;
  const left=minX-pad,top=minY-pad,width=(maxX-minX)+pad*2,height=(maxY-minY)+pad*2;
  svgEl.style.left=left+'px';
  svgEl.style.top=top+'px';
  svgEl.style.width=width+'px';
  svgEl.style.height=height+'px';
  svgEl.setAttribute('viewBox',left+' '+top+' '+width+' '+height);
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
        ms.map(([c,[nm,f]])=>'<tr><td>'+nav('kpi',id.slice(3)+'.'+c,nm)+'</td><td><code class="code-inline">'+highlightLine(f,'sql')+'</code></td></tr>').join('')+'</tbody></table>';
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
    body+=publicIdGuide(n)+goldGuide(n);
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
          return '<tr data-search="'+esc(searchStr)+'"><td>'+esc(c)+'</td><td>'+esc(note)+fkBtn+'</td><td><code class="code-inline">'+highlightLine(expr,'sql')+'</code>'+excluded+'</td></tr>';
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
      '<div class="cv-presets" id="cvPresets">'+Object.entries(canvasPresets).map(([k,p])=>'<button class="cv-preset-btn'+(canvasState.preset===k?' on':'')+'" data-preset="'+k+'">'+esc(p.label)+'</button>').join('')+'</div>'+
      '<div class="cv-domains" id="cvDomains" hidden></div>'+
      '<div class="cv-search-wrap"><input id="cvSearch" type="search" placeholder="Tìm bảng / model / BI…" autocomplete="off"><div class="cv-search-menu" id="cvSearchMenu" hidden></div></div>'+
      '<div class="cv-chips" id="cvChips"></div>'+
      '<button class="cv-chip '+(canvasState.showFk?'on':'')+'" id="cvFkToggle"><span class="dot" style="background:#6366f1"></span>FK nguồn</button>'+
      '<button class="cv-chip '+(canvasState.showLabels?'on':'')+'" id="cvLblToggle"><span class="dot" style="background:#475569"></span>Nhãn quan hệ</button>'+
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
          '<button id="cvIsolateBtn" hidden title="Chỉ hiện các bảng liên quan tới thẻ đang chọn">Chỉ hiện nhánh này</button>'+
        '</div>'+
        '<div class="cv-hint">Rê chuột lên thẻ để soi quan hệ · <span class="cv-leg-up">● Đầu vào</span> · <span class="cv-leg-down">● Đầu ra</span> · Bấm thẻ xem chi tiết · Kéo nền / Lăn chuột</div>'+
      '</div>'+
      '<div class="cv-resize" id="cvResize" hidden title="Kéo để chỉnh độ rộng bảng chi tiết"></div>'+
      '<div class="cv-panel" id="cvPanel" hidden></div>'+
    '</div>';
}
function mountCanvas(focusKey){
  if(canvasState.cleanup){canvasState.cleanup();canvasState.cleanup=null}
  canvasState.hovered=null;
  const model=buildCanvasModel();
  if(focusKey&&model.nodeMap[focusKey]){
    const layer=canvasLayerOf(focusKey);
    if(layer)canvasState.layers.add(layer);
    if(canvasState.preset==='erd'){
      if(!['pg','pg_extra'].includes(layer))canvasState.preset=null;
      else if(canvasState.erdDomain!=='all'){
        const dom=erdDomains.find(d=>d.id===canvasState.erdDomain);
        const tName=focusKey.startsWith('postgres.')?focusKey.slice(9):focusKey;
        if(dom&&dom.tables&&!dom.tables.includes(tName))canvasState.erdDomain='all';
      }
    }else if(canvasState.preset==='gold'){
      if(!['dim','fact','mart'].includes(layer))canvasState.preset=null;
      else if(canvasState.goldDomain!=='all'){
        const dom=goldDomains.find(d=>d.id===canvasState.goldDomain);
        const mName=nodes[focusKey]?.name||'';
        if(dom&&dom.tables&&!dom.tables.includes(mName))canvasState.goldDomain='all';
      }
    }
    canvasState.selected=focusKey;
  }
  const stage=$('cvStage'),world=$('cvWorld'),svgEl=$('cvSvg'),lanesEl=$('cvLanes'),nodesEl=$('cvNodes'),panel=$('cvPanel'),resizeEl=$('cvResize');
  const zoomVal=$('cvZoomVal'),chipsEl=$('cvChips'),domainsEl=$('cvDomains'),isolateBtn=$('cvIsolateBtn'),statsEl=$('cvStats'),searchEl=$('cvSearch'),searchMenu=$('cvSearchMenu');
  const hintEl=stage.querySelector('.cv-hint');
  let curGraph={nodesList:[],edgesList:[]},layoutInfo={lanes:[],W:214,H:66,heights:null,isUml:false};
  let edgePaths=[];
  let edgeLayerEl=null;
  let spaceDown=false;
  const hOf=id=>layoutInfo.heights?.get(id)||layoutInfo.H;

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
      const topPad=layoutInfo.isUml?42:46;
      minX=Math.min(minX,p.x);minY=Math.min(minY,p.y-topPad);
      maxX=Math.max(maxX,p.x+layoutInfo.W);maxY=Math.max(maxY,p.y+hOf(id));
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
    canvasState.ty=r.height/2-(p.y+hOf(id)/2)*canvasState.scale;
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
  const resolveLabelOverlaps=()=>{
    const boxes=[];
    for(const item of edgePaths){
      if(!item.lbl||item.lbl.classList.contains('hidden'))continue;
      boxes.push({item,x:item.bx,y:item.by,hw:item.rw/2+4,hh:10});
    }
    resolveLabelBoxes(boxes);
    for(const b of boxes){
      b.item.lbl.setAttribute('transform','translate('+b.x.toFixed(1)+','+b.y.toFixed(1)+')');
    }
  };
  const syncIsolateBtn=()=>{
    isolateBtn.hidden=!canvasState.selected;
    isolateBtn.classList.toggle('on',canvasState.isolate);
    isolateBtn.textContent=canvasState.isolate?'Hiện toàn bộ':'Chỉ hiện nhánh này';
  };
  const updateInspector=()=>{
    const sel=canvasState.selected;
    syncIsolateBtn();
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
  const updateHighlights=()=>{
    const sel=canvasState.selected;
    const hov=canvasState.hovered;
    const focus=hov||sel;
    const directUp=new Set(),directDown=new Set();
    if(focus){
      for(const e of curGraph.edgesList){
        if(e.to===focus)directUp.add(e.from);
        if(e.from===focus)directDown.add(e.to);
      }
    }
    const lin=focus?canvasLineage(focus,curGraph.edgesList):{up:new Set(),down:new Set()};
    for(const el of nodesEl.children){
      const id=el.dataset.id;
      const isUp=Boolean(focus&&lin.up.has(id));
      const isDown=Boolean(focus&&lin.down.has(id));
      const isIndir=Boolean(focus&&id!==focus&&((isUp&&!directUp.has(id))||(isDown&&!directDown.has(id))));
      el.classList.toggle('sel',id===sel);
      el.classList.toggle('hov',Boolean(hov&&id===hov&&id!==sel));
      el.classList.toggle('up',isUp);
      el.classList.toggle('down',isDown);
      el.classList.toggle('indirect',isIndir);
      el.classList.toggle('dim',Boolean(focus&&id!==focus&&!isUp&&!isDown));
    }
    const isUml=Boolean(layoutInfo.isUml);
    let totalHi=0;
    const activeStates=edgePaths.map(item=>{
      const e=item.edge;
      const isSelfHi=Boolean(focus&&e.self&&e.from===focus);
      const isDirectUp=Boolean(focus&&(e.to===focus&&!e.self)||isSelfHi);
      const isDirectDown=Boolean(focus&&e.from===focus&&!e.self);
      const isIndirUp=Boolean(focus&&!isDirectUp&&!e.self&&lin.up.has(e.from)&&lin.up.has(e.to));
      const isIndirDown=Boolean(focus&&!isDirectDown&&!e.self&&lin.down.has(e.from)&&lin.down.has(e.to));
      const isUp=isDirectUp||isIndirUp;
      const isDown=isDirectDown||isIndirDown;
      if(isUp||isDown)totalHi++;
      return {isDirectUp,isDirectDown,isIndirUp,isIndirDown,isUp,isDown};
    });
    const toFront=[];
    edgePaths.forEach((item,i)=>{
      const e=item.edge;
      const st=activeStates[i];
      const isDim=Boolean(focus&&!st.isUp&&!st.isDown);
      item.el.classList.toggle('up',st.isUp);
      item.el.classList.toggle('down',st.isDown);
      item.el.classList.toggle('indirect',st.isIndirUp||st.isIndirDown);
      item.el.classList.toggle('dim',isDim);
      if(isUml){
        if(e.relType==='composition'){
          item.el.setAttribute('marker-start',st.isUp?'url(#umlCompUp)':st.isDown?'url(#umlCompDown)':'url(#umlComp)');
          item.el.removeAttribute('marker-end');
        }else if(e.relType==='dependency'){
          item.el.removeAttribute('marker-start');
          item.el.setAttribute('marker-end',st.isUp?'url(#umlDepUp)':st.isDown?'url(#umlDepDown)':'url(#umlDep)');
        }else{
          item.el.removeAttribute('marker-start');
          item.el.removeAttribute('marker-end');
        }
        if(item.m1El){
          item.m1El.classList.toggle('up',st.isUp);
          item.m1El.classList.toggle('down',st.isDown);
          item.m1El.classList.toggle('dim',isDim);
        }
        if(item.m2El){
          item.m2El.classList.toggle('up',st.isUp);
          item.m2El.classList.toggle('down',st.isDown);
          item.m2El.classList.toggle('dim',isDim);
        }
      }else{
        item.el.removeAttribute('marker-start');
        item.el.setAttribute('marker-end',st.isUp?'url(#cvArrUp)':st.isDown?'url(#cvArrDown)':e.fk?'url(#cvArrFk)':'url(#cvArr)');
      }
      if(st.isUp||st.isDown)toFront.push(item.el);
      if(item.lbl){
        const showLbl=focus
          ?(st.isDirectUp||st.isDirectDown||((st.isIndirUp||st.isIndirDown)&&(canvasState.showLabels||totalHi<=14)))
          :(canvasState.showLabels||canvasState.isolate);
        item.lbl.classList.toggle('hidden',!showLbl);
        item.lbl.classList.toggle('up',st.isUp);
        item.lbl.classList.toggle('down',st.isDown);
        item.lbl.classList.toggle('dim',isDim);
      }
    });
    if(edgeLayerEl&&toFront.length){
      for(const el of toFront)edgeLayerEl.appendChild(el);
    }
    resolveLabelOverlaps();
  };
  const updateEdgesFor=()=>{
    const isUml=Boolean(layoutInfo.isUml);
    const routed=isUml
      ?computeUmlEdges(curGraph.edgesList,canvasState.positions,curGraph.nodesList,layoutInfo.W,layoutInfo.heights)
      :computeCanvasEdges(curGraph.edgesList,canvasState.positions,curGraph.nodesList,layoutInfo.W,layoutInfo.H);
    for(const item of edgePaths){
      const geom=routed.geoms.get(item.edge);
      if(!geom)continue;
      item.el.setAttribute('d',geom.d);
      item.bx=geom.mx;
      item.by=geom.my;
      if(isUml&&item.m1El&&geom.m1){
        item.m1El.setAttribute('x',geom.m1.x.toFixed(1));
        item.m1El.setAttribute('y',geom.m1.y.toFixed(1));
        item.m1El.setAttribute('text-anchor',geom.m1.anchor);
      }
      if(isUml&&item.m2El&&geom.m2){
        item.m2El.setAttribute('x',geom.m2.x.toFixed(1));
        item.m2El.setAttribute('y',geom.m2.y.toFixed(1));
        item.m2El.setAttribute('text-anchor',geom.m2.anchor);
      }
    }
    resolveLabelOverlaps();
    syncSvgViewport(svgEl,canvasState.positions,curGraph.nodesList.map(n=>n.id),layoutInfo.W,layoutInfo.H,routed.bounds,layoutInfo.heights);
  };
  const renderChips=()=>{
    for(const b of $('cvPresets').querySelectorAll('[data-preset]'))b.classList.toggle('on',b.dataset.preset===canvasState.preset);
    const isErd=canvasState.preset==='erd';
    const isGold=canvasState.preset==='gold';
    domainsEl.hidden=!isErd&&!isGold;
    domainsEl.classList.toggle('gold',isGold);
    if(isErd||isGold){
      const list=isGold?goldDomains:erdDomains;
      const active=isGold?canvasState.goldDomain:canvasState.erdDomain;
      domainsEl.innerHTML=list.map(d=>
        '<button class="cv-domain-btn'+(active===d.id?' on':'')+'" data-domain="'+d.id+'">'+esc(d.label)+'</button>'
      ).join('');
    }
    chipsEl.innerHTML=canvasLayers.map(l=>
      '<button class="cv-chip '+(canvasState.layers.has(l.id)?'on':'')+'" data-layer="'+l.id+'"><span class="dot" style="background:'+l.color+'"></span>'+esc(l.label)+'</button>'
    ).join('');
    $('cvFkToggle').classList.toggle('on',canvasState.showFk);
    $('cvLblToggle').classList.toggle('on',canvasState.showLabels);
    syncIsolateBtn();
  };
  const rebuild=(resetLayout=false,shouldFit=false)=>{
    curGraph=activeCanvasGraph(model);
    if(canvasState.hovered&&!curGraph.nodesList.some(n=>n.id===canvasState.hovered))canvasState.hovered=null;
    layoutInfo=computeCanvasLayout(curGraph.nodesList,curGraph.edgesList,resetLayout);
    const isUml=Boolean(layoutInfo.isUml);
    statsEl.textContent=curGraph.nodesList.length+(isUml?' bảng · ':' nút · ')+curGraph.edgesList.length+' liên kết';
    stage.classList.toggle('sparse',!isUml&&(curGraph.edgesList.length<=24||canvasState.isolate));
    stage.classList.toggle('uml-mode',isUml);
    if(hintEl){
      hintEl.innerHTML=isUml
        ?(layoutInfo.umlKind==='gold'
          ?'UML 2.5 · <strong>◆──</strong> Sở hữu · <strong>───</strong> Nối khóa (Star Schema) · <strong>- - -&gt;</strong> Tổng hợp (Derive) · <code>PK/FK/M</code> Khóa &amp; Chỉ số · Rê chuột để soi'
          :'UML 2.5 · <strong>◆──</strong> Sở hữu (Composition) · <strong>───</strong> Liên kết (Association) · <code>1</code> / <code>0..1</code> / <code>0..*</code> Bội số · Rê chuột lên bảng để soi quan hệ')
        :'Rê chuột lên thẻ để soi quan hệ · <span class="cv-leg-up">● Đầu vào</span> · <span class="cv-leg-down">● Đầu ra</span> · Bấm thẻ xem chi tiết · Kéo nền / Lăn chuột';
    }
    lanesEl.innerHTML=layoutInfo.lanes.map(l=>
      '<div class="cv-lane" style="left:'+l.x+'px;top:'+((l.offsetY||0)-42)+'px;border-color:'+l.color+'55;color:'+l.color+'">'+esc(l.label)+'</div>'
    ).join('');
    const ns='http://www.w3.org/2000/svg';
    svgEl.innerHTML='<defs>'+
      '<marker id="cvArr" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#64748b"/></marker>'+
      '<marker id="cvArrFk" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#6366f1"/></marker>'+
      '<marker id="cvArrUp" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#2563eb"/></marker>'+
      '<marker id="cvArrDown" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto"><path d="M0 0 L7 3.5 L0 7 z" fill="#0d9488"/></marker>'+
      '<marker id="umlComp" markerWidth="14" markerHeight="10" refX="0" refY="5" orient="auto"><path d="M0 5 L7 1 L14 5 L7 9 Z" fill="#1e293b"/></marker>'+
      '<marker id="umlCompUp" markerWidth="14" markerHeight="10" refX="0" refY="5" orient="auto"><path d="M0 5 L7 1 L14 5 L7 9 Z" fill="#2563eb"/></marker>'+
      '<marker id="umlCompDown" markerWidth="14" markerHeight="10" refX="0" refY="5" orient="auto"><path d="M0 5 L7 1 L14 5 L7 9 Z" fill="#0d9488"/></marker>'+
      '<marker id="umlDep" markerWidth="10" markerHeight="10" refX="9" refY="5" orient="auto"><path d="M1 1 L9 5 L1 9" fill="none" stroke="#64748b" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></marker>'+
      '<marker id="umlDepUp" markerWidth="10" markerHeight="10" refX="9" refY="5" orient="auto"><path d="M1 1 L9 5 L1 9" fill="none" stroke="#2563eb" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></marker>'+
      '<marker id="umlDepDown" markerWidth="10" markerHeight="10" refX="9" refY="5" orient="auto"><path d="M1 1 L9 5 L1 9" fill="none" stroke="#0d9488" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></marker>'+
      '</defs><g id="cvEdgeLayer"></g><g id="cvMultLayer"></g><g id="cvLblLayer"></g>';
    edgeLayerEl=svgEl.querySelector('#cvEdgeLayer');
    const multLayerEl=svgEl.querySelector('#cvMultLayer');
    const lblLayerEl=svgEl.querySelector('#cvLblLayer');
    const routed=isUml
      ?computeUmlEdges(curGraph.edgesList,canvasState.positions,curGraph.nodesList,layoutInfo.W,layoutInfo.heights)
      :computeCanvasEdges(curGraph.edgesList,canvasState.positions,curGraph.nodesList,layoutInfo.W,layoutInfo.H);
    edgePaths=[];
    const edgeFrag=document.createDocumentFragment();
    const multFrag=document.createDocumentFragment();
    const lblFrag=document.createDocumentFragment();
    for(const e of curGraph.edgesList){
      const geom=routed.geoms.get(e);
      if(!geom)continue;
      const p=document.createElementNS(ns,'path');
      if(isUml){
        p.setAttribute('class','cv-edge uml '+(e.relType==='composition'?'comp':e.relType==='dependency'?'dep':'assoc'));
        if(e.relType==='composition')p.setAttribute('marker-start','url(#umlComp)');
        else if(e.relType==='dependency')p.setAttribute('marker-end','url(#umlDep)');
      }else{
        p.setAttribute('class','cv-edge'+(e.fk?' fk':''));
        p.setAttribute('marker-end',e.fk?'url(#cvArrFk)':'url(#cvArr)');
      }
      p.setAttribute('d',geom.d);
      edgeFrag.appendChild(p);
      let m1El=null,m2El=null;
      if(isUml&&geom.m1){
        m1El=document.createElementNS(ns,'text');
        m1El.setAttribute('class','uml-mult');
        m1El.setAttribute('x',geom.m1.x.toFixed(1));
        m1El.setAttribute('y',geom.m1.y.toFixed(1));
        m1El.setAttribute('text-anchor',geom.m1.anchor);
        m1El.textContent=geom.m1.text;
        multFrag.appendChild(m1El);
      }
      if(isUml&&geom.m2){
        m2El=document.createElementNS(ns,'text');
        m2El.setAttribute('class','uml-mult');
        m2El.setAttribute('x',geom.m2.x.toFixed(1));
        m2El.setAttribute('y',geom.m2.y.toFixed(1));
        m2El.setAttribute('text-anchor',geom.m2.anchor);
        m2El.textContent=geom.m2.text;
        multFrag.appendChild(m2El);
      }
      const lblText=e.kind||'';
      let lbl=null,rw=0;
      if(lblText){
        lbl=document.createElementNS(ns,'g');
        lbl.setAttribute('class','cv-edge-lbl'+(e.fk&&!isUml?' fk':''));
        lbl.setAttribute('transform','translate('+geom.mx.toFixed(1)+','+geom.my.toFixed(1)+')');
        rw=Math.max(36,lblText.length*6.2+12);
        const rect=document.createElementNS(ns,'rect');
        rect.setAttribute('x',(-rw/2).toFixed(1));
        rect.setAttribute('y','-8');
        rect.setAttribute('width',rw.toFixed(1));
        rect.setAttribute('height','16');
        const t=document.createElementNS(ns,'text');
        t.textContent=lblText;
        lbl.appendChild(rect);
        lbl.appendChild(t);
        lblFrag.appendChild(lbl);
      }
      edgePaths.push({edge:e,el:p,lbl,m1El,m2El,bx:geom.mx,by:geom.my,rw});
    }
    edgeLayerEl.appendChild(edgeFrag);
    multLayerEl.appendChild(multFrag);
    lblLayerEl.appendChild(lblFrag);
    syncSvgViewport(svgEl,canvasState.positions,curGraph.nodesList.map(n=>n.id),layoutInfo.W,layoutInfo.H,routed.bounds,layoutInfo.heights);
    nodesEl.innerHTML=isUml?curGraph.nodesList.map(n=>{
      const p=canvasState.positions[n.id],h=hOf(n.id);
      const {rows,overflow}=umlTableSpec(n.id);
      const nd=nodes[n.id];
      const isSeed=nd?.path.endsWith('.csv');
      const extraCls=n.layer==='pg_extra'?' pg-extra':isSeed?' uml-seed':n.layer==='dim'?' uml-dim':n.layer==='fact'?' uml-fact':n.layer==='mart'?' uml-mart':'';
      const stereo=n.layer==='pg_extra'?'«table · ngoài pipeline»':isSeed?'«seed»':n.layer==='dim'?'«dimension»':n.layer==='fact'?'«fact»':n.layer==='mart'?'«mart»':'«table»';
      const rowsHtml=rows.map(r=>{
        const keyCls=r.tag==='PK,FK'?'pkfk':r.tag==='PK'?'pk':r.tag==='FK'?'fk':r.tag==='M'?'m':'';
        const rowCls=r.tag.startsWith('PK')?' is-pk':'';
        return '<div class="uml-row'+rowCls+'">'+
          '<span class="uml-key '+keyCls+'">'+esc(r.tag)+'</span>'+
          '<span class="uml-col" title="'+esc(r.col)+'">'+esc(r.col)+'</span>'+
          '<span class="uml-type">'+esc(r.type)+'</span></div>';
      }).join('');
      const moreHtml=overflow>0?'<div class="uml-more">… +'+overflow+' cột khác</div>':'';
      return '<div class="cv-node uml-box'+extraCls+'" data-id="'+esc(n.id)+'" style="left:'+p.x+'px;top:'+p.y+'px;height:'+h+'px">'+
        '<div class="uml-head"><div class="uml-stereo">'+stereo+'</div><div class="uml-title" title="'+esc(n.label)+'">'+esc(n.label)+'</div></div>'+
        '<div class="uml-body">'+rowsHtml+moreHtml+'</div></div>';
    }).join(''):curGraph.nodesList.map(n=>{
      const p=canvasState.positions[n.id],layer=canvasLayerMap[n.layer];
      return '<div class="cv-node" data-id="'+esc(n.id)+'" style="left:'+p.x+'px;top:'+p.y+'px;--c:'+layer.color+'">'+
        '<div class="cv-node-top"><span class="cv-tag">'+esc(layer.label)+'</span><span class="cv-badge">'+esc(n.badge)+'</span></div>'+
        '<div class="cv-name" title="'+esc(n.label)+'">'+esc(n.label)+'</div>'+
        '<div class="cv-sub">'+esc(n.sub)+'</div></div>';
    }).join('');
    renderChips();
    updateInspector();
    updateHighlights();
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
  nodesEl.addEventListener('pointerover',e=>{
    if(interaction)return;
    const cardEl=e.target.closest('.cv-node');
    const id=cardEl?.dataset.id||null;
    if(id&&id!==canvasState.hovered){
      canvasState.hovered=id;
      updateHighlights();
    }
  });
  nodesEl.addEventListener('pointerout',e=>{
    if(interaction)return;
    const nextCard=e.relatedTarget?.closest?.('.cv-node');
    const nextId=nextCard&&nodesEl.contains(nextCard)?nextCard.dataset.id:null;
    if(nextId!==canvasState.hovered){
      canvasState.hovered=nextId;
      updateHighlights();
    }
  });
  stage.onpointerleave=()=>{
    if(canvasState.hovered){
      canvasState.hovered=null;
      updateHighlights();
    }
  };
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
      updateEdgesFor();
    }
  };
  const endPointer=()=>{
    if(!interaction)return;
    const act=interaction;
    interaction=null;
    stage.classList.remove('panning');
    if(act.type==='drag'){
      act.el.classList.remove('dragging');
      if(!act.moved){
        canvasState.selected=act.id;
        syncHash(act.id);
        updateInspector();
        updateHighlights();
      }
    }else if(act.type==='pan'&&!act.moved){
      if(canvasState.selected&&!canvasState.isolate){
        canvasState.selected=null;
        syncHash(null);
        updateInspector();
        updateHighlights();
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

  $('cvPresets').onclick=e=>{
    const b=e.target.closest('[data-preset]');
    if(!b)return;
    const p=canvasPresets[b.dataset.preset];
    if(!p)return;
    canvasState.preset=b.dataset.preset;
    canvasState.layers=new Set(p.layers);
    canvasState.showFk=p.fk;
    canvasState.showLabels=p.labels;
    canvasState.hovered=null;
    canvasState.isolate=false;
    canvasState.positions={};
    rebuild(true,true);
  };
  domainsEl.onclick=e=>{
    const b=e.target.closest('[data-domain]');
    if(!b)return;
    if(canvasState.preset==='gold')canvasState.goldDomain=b.dataset.domain;
    else canvasState.erdDomain=b.dataset.domain;
    canvasState.showLabels=false;
    canvasState.hovered=null;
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
    const activePreset=canvasState.preset?canvasPresets[canvasState.preset]:null;
    if(activePreset&&(activePreset.layers.length!==canvasState.layers.size||activePreset.layers.some(id=>!canvasState.layers.has(id)))){
      canvasState.preset=null;
    }
    rebuild(true,true);
  };
  $('cvFkToggle').onclick=()=>{canvasState.showFk=!canvasState.showFk;rebuild(canvasState.preset==='erd',canvasState.preset==='erd')};
  $('cvLblToggle').onclick=()=>{canvasState.showLabels=!canvasState.showLabels;renderChips();updateHighlights()};
  isolateBtn.onclick=()=>{
    if(!canvasState.selected)return;
    canvasState.isolate=!canvasState.isolate;
    rebuild(true,true);
  };
  $('cvZoomIn').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1.22,r.width/2,r.height/2)};
  $('cvZoomOut').onclick=()=>{const r=stage.getBoundingClientRect();zoomAt(1/1.22,r.width/2,r.height/2)};
  $('cvFit').onclick=()=>fitView();
  $('cvReset').onclick=()=>{canvasState.positions={};rebuild(true,true)};

  const jumpTo=id=>{
    const item=model.nodeMap[id];
    if(!item)return;
    let needRebuild=!canvasState.layers.has(item.layer)||canvasState.isolate;
    if(!canvasState.layers.has(item.layer))canvasState.layers.add(item.layer);
    if(canvasState.preset==='erd'){
      if(!['pg','pg_extra'].includes(item.layer)){
        canvasState.preset=null;
        needRebuild=true;
      }else if(canvasState.erdDomain!=='all'){
        const dom=erdDomains.find(d=>d.id===canvasState.erdDomain);
        const tName=id.startsWith('postgres.')?id.slice(9):id;
        if(dom&&dom.tables&&!dom.tables.includes(tName)){
          canvasState.erdDomain='all';
          canvasState.showLabels=false;
          needRebuild=true;
        }
      }
    }else if(canvasState.preset==='gold'){
      if(!['dim','fact','mart'].includes(item.layer)){
        canvasState.preset=null;
        needRebuild=true;
      }else if(canvasState.goldDomain!=='all'){
        const dom=goldDomains.find(d=>d.id===canvasState.goldDomain);
        const mName=nodes[id]?.name||'';
        if(dom&&dom.tables&&!dom.tables.includes(mName)){
          canvasState.goldDomain='all';
          canvasState.showLabels=false;
          needRebuild=true;
        }
      }
    }
    canvasState.selected=id;
    syncHash(id);
    if(needRebuild)rebuild(true,false);
    else{updateInspector();updateHighlights()}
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
      else{updateInspector();updateHighlights()}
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
      else if(canvasState.selected){canvasState.selected=null;syncHash(null);updateInspector();updateHighlights()}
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
  if(impState.cleanup){impState.cleanup();impState.cleanup=null}
  let [page,value='']=location.hash.slice(1).split('/');
  let key='';
  try{key=decodeURIComponent(value)}catch{key=''}
  if(page==='canvas'||page==='lineage')page='catalog';
  if(!Object.hasOwn(pages,page))page='architecture';
  if(page==='code'||page==='notebook'){
    const target=page==='notebook'?ids.find(k=>nodes[k].notebook):current;
    const state=[flow,target||'tasks.oltp.staging_full',0];
    if(page==='code'&&nodes[target]?.notebook)state.push('source');
    location.replace('#'+encodeURIComponent(JSON.stringify(state)));
    return;
  }
  $('menu').innerHTML=Object.entries(pages).map(([id,label])=>
    (groups[id]?'<small>'+groups[id]+'</small>':'')+nav(id,'',label,id===page?'active':'')).join('');
  const views={architecture:studyPage,technology:technologyPage,business:studyPage,recovery:drill,impact:inspect,
    catalog:canvasPage,quality:()=>quality(key),kpi,health};
  $('study').classList.toggle('canvas-mode',page==='catalog'||page==='impact');
  $('study').innerHTML=(page==='catalog'||page==='impact'?'':'<span class="label">'+esc(groups[page]||'D&K · Code Atlas')+'</span><h1>'+pages[page]+'</h1>')+
    (outdated.length?paragraph('Cấu hình BI đã thay đổi. Chạy export_bi.py rồi dựng lại Atlas trước khi dùng quan hệ Superset.'):'')+views[page](page,key);
  if(page==='catalog')mountCanvas(key);
  if(page==='kpi')mountKpi();
  if(page==='quality')mountQuality();
  if(page==='impact')mountImpact(key);
  window.scrollTo(0,0);
  if(page==='technology')mountTechnology();
  if(page==='recovery')mountRecovery();
}
$('study').onchange=e=>{
  const input=e.target;
  if(input.dataset.page)location.hash=input.dataset.page+'/'+encodeURIComponent(input.value);
};
$('home').onclick=()=>{location.hash='architecture'};
