function nbInline(text){
  return esc(text).replace(/\x60([^\x60]+)\x60|\*\*(.+?)\*\*|\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g,
    (_,code,bold,label,url)=>code?'<code>'+code+'</code>':bold?'<strong>'+bold+'</strong>':
      '<a href="'+url+'" target="_blank" rel="noopener noreferrer">'+label+'</a>');
}

function nbTable(rows,format){
  return '<div class="nb-table"><table>'+rows.map((row,i)=>{
    const tag=i?'td':'th';
    return '<tr>'+row.map(value=>'<'+tag+'>'+format(value)+'</'+tag+'>').join('')+'</tr>';
  }).join('')+'</table></div>';
}

function nbMarkdown(source,sections={}){
  const lines=source.split(/\r?\n/);
  let html='';
  for(let i=0;i<lines.length;i++){
    const line=lines[i].trim();
    if(!line)continue;
    const heading=line.match(/^(#{1,6})\s+(.+)/);
    const list=line.match(/^(-|(\d+)\.)\s+/);
    if(heading){
      const tag='h'+heading[1].length;
      html+='<'+tag+'>'+nbInline(heading[2])+'</'+tag+'>';
      const note=sections[line];
      if(note)html+=nbGuide(note.text,note.math);
    }else if(line.startsWith('|')&&/^\|\s*:?-+/.test(lines[i+1])){
      const split=row=>row.trim().slice(1,-1).split('|').map(v=>v.trim());
      const rows=[split(line)];
      i++;
      while(lines[i+1]?.startsWith('|'))rows.push(split(lines[++i]));
      html+=nbTable(rows,nbInline);
    }else if(list){
      const marker=list[2]?/^\d+\.\s+/:/^-\s+/;
      html+=list[2]?'<ol start="'+list[2]+'">':'<ul>';
      do{
        html+='<li>'+nbInline(lines[i].replace(marker,''))+'</li>';
        i++;
      }while(marker.test(lines[i]));
      i--;
      html+=list[2]?'</ol>':'</ul>';
    }else html+='<p>'+nbInline(line)+'</p>';
  }
  return html;
}

function nbPython(line){
  const tokens=/(#[^\n]*|^%\w+)|([frb]?"(?:\\.|[^"\\])*"|[frb]?'(?:\\.|[^'\\])*')|\b(import|from|as|for|if|else|in|is|not|and|or|return|while|try|except|with|raise)\b|\b(def|class|True|False|None)\b|\b(\d+(?:\.\d+)?(?:e[+-]?\d+)?)\b|(\b[a-zA-Z_]\w*)(?=\()|[^\w\s]/g;
  return line.replace(tokens,(token,comment,str,control,keyword,num,call)=>{
    const color=comment?'comment':str?'string':control?'control':keyword?'keyword':num?'number':call?'call':'';
    return color?'<span class="nb-'+color+'">'+esc(token)+'</span>':esc(token);
  });
}

function nbOutput(output){
  if(output.png)return '<button class="nb-chart" title="Phóng to biểu đồ"><img alt="Biểu đồ đã lưu" src="data:image/png;base64,'+esc(output.png)+'"></button>';
  if(output.rows)return (output.shape?'<div class="nb-shape">'+esc(output.shape)+'</div>':'')+nbTable(output.rows,esc);
  if(output.error)return '<pre class="nb-error">'+esc(output.error)+'</pre>';
  return '<pre>'+esc(output.text)+'</pre>';
}

function nbIcon(path){
  return '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="'+path+'"/></svg>';
}

function nbGuide(text,math){
  const [question,...answer]=text.split('\n');
  return '<div class="nb-note"><strong>'+esc(question)+'</strong>'+
    answer.map(p=>'<p>'+esc(p)+'</p>').join('')+
    '<details class="nb-math"><summary>Cơ sở toán học</summary>'+
    math.map(p=>'<p>'+nbInline(p)+'</p>').join('')+'</details></div>';
}

function nbCodeCell(cell,node){
  const lines=src[node.path].slice(cell.start-1,cell.end);
  const guide=node.steps.find(([start,end])=>start<=cell.start&&cell.start<=end);
  const code=lines.map((line,i)=>'<span class="nb-line" data-number="'+(i+1)+'">'+nbPython(line)+'</span>').join('\n');
  return '<div class="nb-editor"><details open class="nb-fold nb-input"><summary aria-label="Thu gọn hoặc mở mã"><span class="nb-count">['+
    esc(cell.execution??' ')+']</span><code>'+esc(lines[0])+' …</code></summary>'+
    '<pre>'+code+'</pre></details><div class="nb-actions">'+
    (guide?'<button class="nb-explain" aria-expanded="false">'+nbIcon('M2 2h12v9H7l-4 3v-3H2zM5 5h6M5 8h4')+'Giải thích</button>':'')+
    '<button class="nb-copy">'+nbIcon('M5 5h8v9H5zM3 11H2V2h8v1')+'Sao chép</button>'+
    '<span>'+esc(node.notebook.language)+'</span></div>'+
    (guide?'<div class="nb-guide" hidden>'+nbGuide(guide[2],node.math[cell.start])+'</div>':'')+'</div>'+
    (cell.outputs.length?'<details open class="nb-fold nb-output"><summary aria-label="Thu gọn hoặc mở kết quả"><code>Kết quả đã ẩn</code></summary>'+
      cell.outputs.map(nbOutput).join('')+'</details>':'');
}

function renderNotebook(node,line){
  const root=$('notebook'),{cells,language,version}=node.notebook;
  const codeCells=cells.filter(c=>c.type==='code');
  root.hidden=false;
  root.innerHTML='<div class="nb-tabs"><a href="#architecture/">← Code Atlas</a>'+
    '<span class="nb-filename">'+nbIcon('M4 1h10v14H4zM2 4h3M2 8h3M2 12h3M8 5h3')+esc(node.name)+'</span>'+
    '<button id="nbSource">'+nbIcon('M5 4L1 8l4 4M11 4l4 4-4 4M9 2L7 14')+'Mã nguồn</button></div>'+
    '<div class="nb-toolbar"><button id="nbOutlineToggle" aria-controls="nbOutline">'+nbIcon('M1 2h14v12H1zM6 2v12')+'Mục lục</button>'+
    '<button id="nbInputs">'+nbIcon('M1 3h14M1 13h14M5 6l-2 2 2 2M11 6l2 2-2 2')+'<span></span></button>'+
    '<button id="nbOutputs">'+nbIcon('M1 2h14v5H1zM3 10h10M3 13h6')+'<span></span></button>'+
    '<span class="nb-runtime">'+esc(language+' '+version)+'</span></div>'+
    '<div class="nb-workspace"><nav id="nbOutline" aria-label="Mục lục notebook"></nav>'+
    '<div id="nbSurface" tabindex="0">'+cells.map((cell,i)=>{
      const content=cell.type==='code'?nbCodeCell(cell,node):cell.type==='markdown'?nbMarkdown(cell.source,node.sections):'<pre>'+esc(cell.source)+'</pre>';
      return '<article class="nb-cell '+(cell.type==='code'?'nb-code':'nb-prose')+'" data-cell="'+i+'">'+content+'</article>';
    }).join('')+'</div></div>'+
    '<div class="nb-status"><span>Chỉ đọc · Kết quả đã lưu</span><span>'+cells.length+' ô · '+codeCells.length+' ô mã</span></div>'+
    '<dialog id="nbZoom"><button aria-label="Đóng biểu đồ">×</button><img alt="Biểu đồ phóng to"></dialog>';
  const surface=$('nbSurface'),outline=$('nbOutline');
  const narrow=matchMedia('(max-width: 800px)');
  function showOutline(show){
    outline.hidden=!show;
    $('nbOutlineToggle').setAttribute('aria-expanded',show);
  }
  showOutline(!narrow.matches);
  $('nbOutlineToggle').onclick=()=>showOutline(outline.hidden);
  const headings=[...surface.querySelectorAll('h1,h2,h3,h4,h5,h6')];
  outline.innerHTML='<div>Đề mục</div>'+headings.map(h=>'<button class="nb-'+h.localName+'">'+esc(h.textContent)+'</button>').join('');
  const entries=[...outline.querySelectorAll('button')];
  entries.forEach((button,i)=>button.onclick=()=>{
    headings[i].scrollIntoView({block:'start'});
    if(narrow.matches)showOutline(false);
  });
  const articles=[...surface.children];
  let active=-1;
  function syncPosition(){
    const top=surface.getBoundingClientRect().top+36;
    const next=headings.findLastIndex(h=>h.getBoundingClientRect().top<=top);
    if(active!==next){
      entries[active]?.removeAttribute('aria-current');
      entries[next]?.setAttribute('aria-current','true');
      active=next;
    }
    const index=cells.findIndex((cell,i)=>cell.type==='code'&&articles[i].getBoundingClientRect().bottom>top);
    selectedLine=cells[index]?.start||codeCells.at(-1)?.start||0;
  }
  surface.onscroll=syncPosition;
  $('nbSource').onclick=()=>go(current,selectedLine,flow,'source');
  function foldAll(button,selector,label){
    const panels=[...surface.querySelectorAll(selector)];
    const update=()=>button.querySelector('span').textContent=(panels.some(p=>p.open)?'Gập ':'Mở ')+label;
    button.hidden=!panels.length;
    button.onclick=()=>{
      const open=!panels.some(p=>p.open);
      const anchor=articles.find(el=>el.getBoundingClientRect().bottom>surface.getBoundingClientRect().top);
      const top=anchor.getBoundingClientRect().top;
      panels.forEach(p=>p.open=open);
      surface.scrollTop+=anchor.getBoundingClientRect().top-top;
      update();
    };
    panels.forEach(p=>p.ontoggle=update);
    update();
  }
  foldAll($('nbInputs'),'.nb-input','mã');
  foldAll($('nbOutputs'),'.nb-output','kết quả');
  const zoom=$('nbZoom');
  zoom.onclick=()=>zoom.close();
  surface.onclick=async event=>{
    const button=event.target.closest('button');
    if(!button)return;
    if(button.matches('.nb-explain')){
      const guide=button.closest('.nb-editor').querySelector('.nb-guide');
      guide.hidden=!guide.hidden;
      button.setAttribute('aria-expanded',!guide.hidden);
    }else if(button.matches('.nb-copy')){
      const cell=cells[button.closest('article').dataset.cell];
      try{
        await navigator.clipboard.writeText(src[node.path].slice(cell.start-1,cell.end).join('\n'));
        button.lastChild.textContent='Đã chép';
      }catch{
        button.lastChild.textContent='Không chép được';
      }
      setTimeout(()=>button.lastChild.textContent='Sao chép',1800);
    }else if(button.matches('.nb-chart')){
      zoom.querySelector('img').src=button.firstChild.src;
      zoom.showModal();
    }
  };
  const match=cells.findIndex(c=>c.start<=line&&line<=c.end);
  if(match>=0){
    const target=articles[match].querySelectorAll('.nb-line')[line-cells[match].start];
    target.classList.add('nb-hit');
    target.scrollIntoView({block:'start',inline:'nearest'});
  }
  syncPosition();
}
