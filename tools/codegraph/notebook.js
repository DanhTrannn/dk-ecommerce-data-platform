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

function nbReadBraced(s,i){
  if(s[i]!=='{')return null;
  let d=0;
  for(let j=i;j<s.length;j++){
    if(s[j]==='{')d++;
    else if(s[j]==='}'){
      d--;
      if(d===0)return {body:s.slice(i+1,j),end:j+1};
    }
  }
  return null;
}

function nbExprInner(s){
  let out='';
  for(let i=0;i<s.length;){
    if(s.startsWith('\\frac',i)&&!/[a-zA-Z]/.test(s[i+5]||'')){
      let k=i+5;
      while(s[k]===' ')k++;
      const a=nbReadBraced(s,k);
      if(a){
        let k2=a.end;
        while(s[k2]===' ')k2++;
        const b=nbReadBraced(s,k2);
        if(b){
          out+='<span class="nb-frac"><span class="nb-num">'+nbExprInner(a.body)+'</span><span class="nb-den">'+nbExprInner(b.body)+'</span></span>';
          i=b.end;continue;
        }
      }
    }
    if(s.startsWith('\\sqrt',i)&&!/[a-zA-Z]/.test(s[i+5]||'')){
      let k=i+5;
      while(s[k]===' ')k++;
      const a=nbReadBraced(s,k);
      if(a){
        out+='<span class="nb-sqrt"><span class="nb-rad">√</span><span class="nb-rad-body">'+nbExprInner(a.body)+'</span></span>';
        i=a.end;continue;
      }
    }
    if(s.startsWith('\\text',i)&&!/[a-zA-Z]/.test(s[i+5]||'')){
      let k=i+5;
      while(s[k]===' ')k++;
      const a=nbReadBraced(s,k);
      if(a){
        out+='<span class="nb-mtext">'+a.body+'</span>';
        i=a.end;continue;
      }
    }
    if(s.startsWith('\\bar',i)&&!/[a-zA-Z]/.test(s[i+4]||'')){
      let k=i+4;
      while(s[k]===' ')k++;
      const a=nbReadBraced(s,k);
      if(a){
        out+='<span class="nb-bar">'+nbExprInner(a.body)+'</span>';
        i=a.end;continue;
      }
    }
    if(s[i]==='^'||s[i]==='_'){
      const tag=s[i]==='^'?'sup':'sub';
      const a=nbReadBraced(s,i+1);
      if(a){
        out+='<'+tag+'>'+nbExprInner(a.body)+'</'+tag+'>';
        i=a.end;continue;
      }
      const m=s.slice(i+1).match(/^[a-zA-Z0-9]+/);
      if(m){
        out+='<'+tag+'>'+m[0]+'</'+tag+'>';
        i+=1+m[0].length;continue;
      }
    }
    out+=s[i++];
  }
  return out
    .replace(/\\mathbb\{E\}/g,'<span class="nb-bb">E</span>')
    .replace(/\\sum\b/g,'<span class="nb-op">∑</span>')
    .replace(/\\(ln|exp|max|min|corr|std|mean|median|round|log1p|clip|floor|cdf)\b/g,'<span class="nb-fn">$1</span>')
    .replace(/\\theta\b/g,'θ').replace(/\\lambda\b/g,'λ').replace(/\\mu\b/g,'μ')
    .replace(/\\sigma\b/g,'σ').replace(/\\alpha\b/g,'α').replace(/\\rho\b/g,'ρ')
    .replace(/\\Delta\b/g,'Δ').replace(/\\delta\b/g,'δ')
    .replace(/\\lfloor\b/g,'⌊').replace(/\\rfloor\b/g,'⌋')
    .replace(/\\times\b/g,'×').replace(/\\cdot\b/g,'·').replace(/\\div\b/g,'÷')
    .replace(/\\approx\b/g,'≈').replace(/\\le\b/g,'≤').replace(/\\ge\b/g,'≥')
    .replace(/\\ne\b/g,'≠').replace(/\\sim\b/g,'~').replace(/\\implies\b/g,'⇒')
    .replace(/\\iff\b/g,'⇔').replace(/\\to\b/g,'→').replace(/\\dots\b/g,'…')
    .replace(/\\quad\b/g,'<span class="nb-quad"></span>').replace(/\\mid\b/g,'|')
    .replace(/\\%/g,'%').replace(/\\_/g,'_').replace(/\\&amp;/g,'&amp;');
}

function nbExpr(raw){
  return nbExprInner(esc(raw));
}

function nbVisual(kind){
  const f='font-family="Segoe UI,system-ui,sans-serif"';
  const m='font-family="Consolas,Liberation Mono,monospace"';
  const wrap=(h,body)=>'<svg viewBox="0 0 560 '+h+'" '+f+' aria-hidden="true">'+body+'</svg>';
  const svgs={
    logseries_vs_poisson:()=>wrap(128,
      '<text x="16" y="18" fill="#cbd5e1" font-size="12" font-weight="600">So khớp tỷ lệ % khách theo số đơn k (1 → 10+)</text>'+
      '<line x1="40" y1="96" x2="532" y2="96" stroke="#475569" stroke-width="1.2"/>'+
      '<rect x="52" y="36" width="28" height="60" rx="2" fill="#64748b"/>'+
      '<rect x="98" y="66" width="28" height="30" rx="2" fill="#64748b"/>'+
      '<rect x="144" y="79" width="28" height="17" rx="2" fill="#64748b"/>'+
      '<rect x="190" y="85" width="28" height="11" rx="2" fill="#64748b"/>'+
      '<rect x="236" y="89" width="28" height="7" rx="2" fill="#64748b"/>'+
      '<rect x="282" y="91" width="28" height="5" rx="2" fill="#64748b"/>'+
      '<rect x="328" y="92" width="28" height="4" rx="2" fill="#64748b"/>'+
      '<rect x="374" y="84" width="28" height="12" rx="2" fill="#64748b"/>'+
      '<polyline fill="none" stroke="#38bdf8" stroke-width="2.4" points="66,38 112,67 158,79 204,85 250,89 296,91 342,92 388,83"/>'+
      '<polyline fill="none" stroke="#f87171" stroke-width="2.2" stroke-dasharray="5 3" points="66,80 112,65 158,64 204,70 250,80 296,88 342,92 388,95"/>'+
      '<text x="66" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">1</text>'+
      '<text x="112" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">2</text>'+
      '<text x="158" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">3</text>'+
      '<text x="204" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">4</text>'+
      '<text x="250" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">5</text>'+
      '<text x="296" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">6</text>'+
      '<text x="342" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">7</text>'+
      '<text x="388" y="110" fill="#94a3b8" font-size="10" text-anchor="middle">10+</text>'+
      '<rect x="424" y="34" width="10" height="10" fill="#64748b"/><text x="440" y="43" fill="#cbd5e1" font-size="10.5">H&amp;M (42%)</text>'+
      '<line x1="422" y1="56" x2="436" y2="56" stroke="#38bdf8" stroke-width="2.5"/><text x="440" y="59" fill="#7dd3fc" font-size="10.5">Log-series (41%)</text>'+
      '<line x1="422" y1="72" x2="436" y2="72" stroke="#f87171" stroke-width="2.2" stroke-dasharray="4 2"/><text x="440" y="75" fill="#fca5a5" font-size="10.5">Poisson (11,3%)</text>'+
      '<text x="40" y="124" fill="#94a3b8" font-size="10">Sai lệch cực đại: Log-series = 1,1 điểm % (chọn) · Poisson = 30,7 điểm % (loại)</text>'),
    theta_horizon:()=>wrap(106,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Co giãn tham số θ theo độ dài lịch sử T (hằng số α ≈ 0,1141 năm)</text>'+
      '<rect x="16" y="34" width="156" height="46" rx="6" fill="#1e293b" stroke="#475569"/>'+
      '<text x="94" y="53" fill="#93c5fd" font-size="11.5" font-weight="700" text-anchor="middle">3 tháng (T = 0,25)</text>'+
      '<text x="94" y="70" fill="#cbd5e1" font-size="10.5" text-anchor="middle">1 lần: 59,2% vs 57,9%</text>'+
      '<path d="M176 57 L196 57" stroke="#38bdf8" stroke-width="1.8"/><polygon points="196,52 204,57 196,62" fill="#38bdf8"/>'+
      '<rect x="208" y="32" width="150" height="50" rx="6" fill="#14222f" stroke="#38bdf8" stroke-width="1.8"/>'+
      '<text x="283" y="51" fill="#7dd3fc" font-size="11.5" font-weight="700" text-anchor="middle">6 tháng · Mốc α</text>'+
      '<text x="283" y="69" fill="#abe3d3" font-size="10.5" text-anchor="middle" '+m+'>θ ≈ 0,814 → α ≈ 0,1141</text>'+
      '<path d="M362 57 L382 57" stroke="#34d399" stroke-width="1.8"/><polygon points="382,52 390,57 382,62" fill="#34d399"/>'+
      '<rect x="394" y="34" width="150" height="46" rx="6" fill="#132623" stroke="#34d399"/>'+
      '<text x="469" y="53" fill="#6ee7b7" font-size="11.5" font-weight="700" text-anchor="middle">12 tháng (T = 1,0)</text>'+
      '<text x="469" y="70" fill="#cbd5e1" font-size="10.5" text-anchor="middle">θ ≈ 0,898 · 39,4% vs 42%</text>'+
      '<text x="16" y="99" fill="#94a3b8" font-size="10.5">Kỳ càng dài (T tăng) ⇒ θ càng tiến gần 1 ⇒ tỷ lệ khách chỉ mua 1 lần giảm dần.</text>'),
    gap_shrink:()=>wrap(106,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Khách mua k = 2 đơn/năm: rải đều vs co ngắn khoảng chờ (c = 0,518)</text>'+
      '<text x="16" y="45" fill="#fca5a5" font-size="10.5" font-weight="600">Rải đều 365/(k+1):</text>'+
      '<rect x="148" y="34" width="380" height="16" rx="3" fill="#1e293b"/>'+
      '<rect x="275" y="34" width="126" height="16" fill="#7f3742"/>'+
      '<text x="338" y="46" fill="#fecdd3" font-size="10" font-weight="700" text-anchor="middle">121,7 ngày</text>'+
      '<text x="16" y="74" fill="#6ee7b7" font-size="10.5" font-weight="600">Mô hình co ngắn:</text>'+
      '<rect x="148" y="63" width="380" height="16" rx="3" fill="#1e293b"/>'+
      '<rect x="292" y="63" width="94" height="16" fill="#0d9488"/>'+
      '<text x="339" y="75" fill="#ecfdf5" font-size="10" font-weight="700" text-anchor="middle">90,2 ngày</text>'+
      '<text x="148" y="97" fill="#94a3b8" font-size="10.5">1 − c/k = 1 − 0,518/2 = 0,741  (thu ngắn 25,9% so với rải đều; k lớn thì co ít hơn)</text>'),
    exp_cdf:()=>wrap(118,
      '<text x="16" y="18" fill="#cbd5e1" font-size="12" font-weight="600">Phân phối mũ (k = 2, μ = 90,2 ngày): xác suất quay lại trong t ≤ 30 ngày</text>'+
      '<path d="M46 92 L46 32 Q110 56 170 68 Q300 84 520 90 L520 92 Z" fill="#1e293b"/>'+
      '<path d="M46 92 L46 32 Q88 48 134 61 L134 92 Z" fill="#0d9488" opacity=".65"/>'+
      '<path d="M46 32 Q110 56 170 68 Q300 84 520 90" fill="none" stroke="#38bdf8" stroke-width="2.2"/>'+
      '<line x1="134" y1="30" x2="134" y2="94" stroke="#fbbf24" stroke-width="1.6" stroke-dasharray="3 2"/>'+
      '<text x="90" y="76" fill="#ecfdf5" font-size="10.5" font-weight="700" text-anchor="middle">28,3%</text>'+
      '<text x="134" y="106" fill="#fde68a" font-size="10" text-anchor="middle">t = 30 ngày</text>'+
      '<text x="46" y="106" fill="#94a3b8" font-size="10" text-anchor="middle">0</text>'+
      '<text x="320" y="70" fill="#94a3b8" font-size="10.5">Phần còn chờ: e^(−30/90,2) ≈ 71,7%</text>'+
      '<text x="46" y="116" fill="#94a3b8" font-size="10">H&amp;M thực tế: 33,7% · Mô hình mũ: 28,3% · Rải đều: 21,9%</text>'),
    lognormal_skew:()=>wrap(118,
      '<text x="16" y="18" fill="#cbd5e1" font-size="12" font-weight="600">Chuyển từ thang log (hình chuông) về độ phổ biến thực (lệch phải)</text>'+
      '<rect x="16" y="28" width="212" height="78" rx="6" fill="#1e293b" stroke="#38bdf8"/>'+
      '<path d="M32 90 Q70 88 92 60 Q122 24 152 60 Q174 88 212 90" fill="#38bdf8" opacity=".28" stroke="#38bdf8" stroke-width="2"/>'+
      '<text x="122" y="100" fill="#7dd3fc" font-size="10" text-anchor="middle">Z = ln(u) ~ N(0, σ = 1,35)</text>'+
      '<path d="M236 66 L282 66" stroke="#34d399" stroke-width="2"/><polygon points="282,61 290,66 282,71" fill="#34d399"/>'+
      '<text x="260" y="57" fill="#6ee7b7" font-size="10.5" font-weight="700" text-anchor="middle" '+m+'>exp(Z)</text>'+
      '<rect x="298" y="28" width="246" height="78" rx="6" fill="#132623" stroke="#34d399"/>'+
      '<path d="M312 90 Q328 34 352 66 Q390 86 530 89" fill="#34d399" opacity=".3" stroke="#34d399" stroke-width="2"/>'+
      '<text x="421" y="56" fill="#fde68a" font-size="10.5" font-weight="700" text-anchor="middle">+1σ trên log ⇒ ×3,86 lượt bán</text>'+
      '<text x="421" y="100" fill="#abe3d3" font-size="10" text-anchor="middle">Ít mẫu bán rất chạy · nhiều mẫu bán vừa</text>'),
    top_share_pareto:()=>wrap(106,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Độ tập trung doanh số theo số chiếc (60 mẫu, top 10% = 6 mẫu đầu)</text>'+
      '<text x="16" y="45" fill="#cbd5e1" font-size="10.5">H&amp;M thực tế:</text>'+
      '<rect x="118" y="33" width="221" height="18" rx="3" fill="#64748b"/>'+
      '<rect x="342" y="33" width="199" height="18" rx="3" fill="#1e293b"/>'+
      '<text x="228" y="46" fill="#f1f5f9" font-size="10.5" font-weight="700" text-anchor="middle">Top 10%: 52,7%</text>'+
      '<text x="441" y="46" fill="#94a3b8" font-size="10" text-anchor="middle">90% còn lại: 47,3%</text>'+
      '<text x="16" y="75" fill="#7dd3fc" font-size="10.5">Log-normal:</text>'+
      '<rect x="118" y="63" width="207" height="18" rx="3" fill="#0d9488"/>'+
      '<rect x="328" y="63" width="213" height="18" rx="3" fill="#1e293b"/>'+
      '<text x="221" y="76" fill="#ecfdf5" font-size="10.5" font-weight="700" text-anchor="middle">Top 10%: 49,4%</text>'+
      '<text x="434" y="76" fill="#94a3b8" font-size="10" text-anchor="middle">90% còn lại: 50,6%</text>'+
      '<text x="16" y="99" fill="#94a3b8" font-size="10.5">Chênh lệch = 3,3 điểm % (trung bình qua 500 lần rút mẫu ngẫu nhiên).</text>'),
    geometric_chain:()=>wrap(106,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Quá trình chọn giỏ hàng (phân phối Hình học, p = 0,296)</text>'+
      '<rect x="16" y="38" width="84" height="36" rx="6" fill="#14222f" stroke="#38bdf8"/>'+
      '<text x="58" y="60" fill="#7dd3fc" font-size="11.5" font-weight="700" text-anchor="middle">Mẫu #1</text>'+
      '<path d="M104 56 L176 56" stroke="#34d399" stroke-width="2"/><polygon points="176,51 184,56 176,61" fill="#34d399"/>'+
      '<text x="142" y="49" fill="#6ee7b7" font-size="10" text-anchor="middle">thêm 70,4%</text>'+
      '<rect x="188" y="38" width="84" height="36" rx="6" fill="#14222f" stroke="#38bdf8"/>'+
      '<text x="230" y="60" fill="#7dd3fc" font-size="11.5" font-weight="700" text-anchor="middle">Mẫu #2</text>'+
      '<path d="M276 56 L348 56" stroke="#fbbf24" stroke-width="2"/><polygon points="348,51 356,56 348,61" fill="#fbbf24"/>'+
      '<text x="314" y="49" fill="#fde68a" font-size="10" text-anchor="middle">dừng 29,6%</text>'+
      '<rect x="360" y="38" width="184" height="36" rx="6" fill="#132623" stroke="#34d399"/>'+
      '<text x="452" y="60" fill="#6ee7b7" font-size="11.5" font-weight="700" text-anchor="middle">P(K = 2) = 0,704 × 0,296 = 20,8%</text>'+
      '<text x="16" y="96" fill="#94a3b8" font-size="10.5">Trung bình E[K] = 1/p ≈ 3,37 mẫu/đơn · Sai lệch lớn nhất (1–7 mẫu): 1,6 điểm %</text>'),
    bernoulli_cod:()=>wrap(96,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Phép thử Bernoulli: bốc ngẫu nhiên U trong [0, 1)</text>'+
      '<rect x="16" y="34" width="316" height="32" rx="5" fill="#0d9488"/>'+
      '<rect x="336" y="34" width="208" height="32" rx="5" fill="#334155"/>'+
      '<text x="174" y="54" fill="#ecfdf5" font-size="12" font-weight="700" text-anchor="middle">U &lt; 0,6 → COD (60% · ~600/1.000 đơn)</text>'+
      '<text x="440" y="54" fill="#cbd5e1" font-size="12" text-anchor="middle">U ≥ 0,6 → Online (40%)</text>'+
      '<text x="16" y="84" fill="#94a3b8" font-size="10.5" '+m+'>0.0</text>'+
      '<text x="334" y="84" fill="#fde68a" font-size="10.5" font-weight="700" text-anchor="middle" '+m+'>p = 0.6</text>'+
      '<text x="544" y="84" fill="#94a3b8" font-size="10.5" text-anchor="end" '+m+'>1.0</text>'),
    uniform_delivery:()=>wrap(108,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Đà Nẵng: chọn đều rời rạc [4, 6] + mốc cắt giờ lấy hàng 10h30</text>'+
      '<rect x="28" y="38" width="54" height="36" rx="4" fill="#38bdf8"/><text x="55" y="60" fill="#0f172a" font-size="11" font-weight="700" text-anchor="middle">4 ngày</text>'+
      '<rect x="92" y="38" width="54" height="36" rx="4" fill="#34d399"/><text x="119" y="60" fill="#0f172a" font-size="11" font-weight="700" text-anchor="middle">5 (TB)</text>'+
      '<rect x="156" y="38" width="54" height="36" rx="4" fill="#38bdf8"/><text x="183" y="60" fill="#0f172a" font-size="11" font-weight="700" text-anchor="middle">6 ngày</text>'+
      '<text x="119" y="90" fill="#94a3b8" font-size="10" text-anchor="middle">Mỗi mức xác suất 1/3</text>'+
      '<rect x="244" y="34" width="300" height="58" rx="6" fill="#1e293b" stroke="#475569"/>'+
      '<text x="258" y="53" fill="#fde68a" font-size="10.5" font-weight="700" '+m+'>_pickup_midnight (cắt 10h30 giờ VN)</text>'+
      '<text x="258" y="70" fill="#cbd5e1" font-size="10.5">Xuất T2 11h00 → lấy T3 + 4 đi + 1 trễ = Chủ nhật</text>'+
      '<text x="258" y="85" fill="#94a3b8" font-size="10">Ghi chú: markdown cũ ghi giờ đặt, code dùng giờ xuất.</text>'),
    pipeline_r01_r07:()=>wrap(106,
      '<text x="16" y="20" fill="#cbd5e1" font-size="12" font-weight="600">Chuỗi ghép 7 quy luật tạo đơn trực tuyến trong cấu hình 1m.yml</text>'+
      '<rect x="16" y="34" width="76" height="36" rx="5" fill="#14222f" stroke="#38bdf8"/><text x="54" y="50" fill="#7dd3fc" font-size="10.5" font-weight="700" text-anchor="middle">R01</text><text x="54" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">số đơn k</text>'+
      '<path d="M94 52 L104 52" stroke="#64748b" stroke-width="1.6"/>'+
      '<rect x="106" y="34" width="76" height="36" rx="5" fill="#14222f" stroke="#38bdf8"/><text x="144" y="50" fill="#7dd3fc" font-size="10.5" font-weight="700" text-anchor="middle">R02</text><text x="144" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">ngày chờ μ</text>'+
      '<path d="M184 52 L194 52" stroke="#64748b" stroke-width="1.6"/>'+
      '<rect x="196" y="34" width="76" height="36" rx="5" fill="#132623" stroke="#34d399"/><text x="234" y="50" fill="#6ee7b7" font-size="10.5" font-weight="700" text-anchor="middle">R05</text><text x="234" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">ngày &amp; giờ</text>'+
      '<path d="M274 52 L284 52" stroke="#64748b" stroke-width="1.6"/>'+
      '<rect x="286" y="34" width="84" height="36" rx="5" fill="#132623" stroke="#34d399"/><text x="328" y="50" fill="#6ee7b7" font-size="10.5" font-weight="700" text-anchor="middle">R04 + R03</text><text x="328" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">giỏ &amp; mẫu</text>'+
      '<path d="M372 52 L382 52" stroke="#64748b" stroke-width="1.6"/>'+
      '<rect x="384" y="34" width="76" height="36" rx="5" fill="#23281d" stroke="#eab308"/><text x="422" y="50" fill="#fde68a" font-size="10.5" font-weight="700" text-anchor="middle">R07</text><text x="422" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">ngày giao</text>'+
      '<path d="M462 52 L472 52" stroke="#64748b" stroke-width="1.6"/>'+
      '<rect x="474" y="34" width="70" height="36" rx="5" fill="#24181c" stroke="#f87171"/><text x="509" y="50" fill="#fca5a5" font-size="10.5" font-weight="700" text-anchor="middle">R06</text><text x="509" y="63" fill="#cbd5e1" font-size="9.5" text-anchor="middle">số sao</text>'+
      '<text x="280" y="93" fill="#abe3d3" font-size="11" font-weight="700" text-anchor="middle" '+m+'>260.000 khách × 3,846 đơn/khách ≈ 1.000.000 đơn online</text>')
  };
  return svgs[kind]?svgs[kind]():'';
}

function nbMath(math){
  if(Array.isArray(math))return math.map(p=>'<p>'+nbInline(p)+'</p>').join('');
  if(!math||typeof math!=='object')return '';
  if(math.kind==='method'){
    return '<div class="nb-method">'+
      (math.libs?.length?'<div class="nb-method-lib">'+math.libs.map(l=>'<code>'+esc(l)+'</code>').join('')+'</div>':'')+
      (math.points?.length?'<ul>'+math.points.map(p=>'<li>'+nbInline(p)+'</li>').join('')+'</ul>':'')+
      (math.note?'<div class="nb-m-note">'+nbInline(math.note)+'</div>':'')+
    '</div>';
  }
  let html='<div class="nb-m-body">';
  if(math.model||math.code){
    html+='<div class="nb-m-head">'+(math.model?'<span class="nb-m-badge">'+esc(math.model)+'</span>':'')+
      (math.code?'<code class="nb-m-code">'+esc(math.code)+'</code>':'')+'</div>';
  }
  if(math.intuition)html+='<p class="nb-m-intuit">'+nbInline(math.intuition)+'</p>';
  if(math.formulas?.length){
    html+='<div class="nb-eq-list">'+math.formulas.map(f=>
      '<div class="nb-eq'+(f.tone?' '+esc(f.tone):'')+'">'+
        (f.label?'<div class="nb-eq-lbl">'+esc(f.label)+'</div>':'')+
        '<div class="nb-eq-math">'+nbExpr(f.expr)+'</div>'+
        (f.code?'<div class="nb-eq-code"><span>Code</span><code>'+nbPython(f.code)+'</code></div>':'')+
      '</div>'
    ).join('')+'</div>';
  }
  if(math.visual){
    const svg=nbVisual(math.visual);
    if(svg)html+='<div class="nb-vis">'+svg+'</div>';
  }
  if(math.vars?.length){
    html+='<table class="nb-vars"><thead><tr><th>Ký hiệu</th><th>Trong code</th><th>Ý nghĩa dễ hiểu</th></tr></thead><tbody>'+
      math.vars.map(([sym,codeVar,desc])=>'<tr><td>'+nbExpr(sym)+'</td><td><code>'+esc(codeVar)+'</code></td><td>'+nbInline(desc)+'</td></tr>').join('')+
    '</tbody></table>';
  }
  if(math.compare?.length){
    html+='<div class="nb-cmp">'+math.compare.map(c=>
      '<div class="nb-cmp-card'+(c.tone?' '+esc(c.tone):'')+'">'+
        '<strong>'+esc(c.name)+'</strong>'+
        (c.formula?'<div class="nb-eq-math" style="font-size:13.5px">'+nbExpr(c.formula)+'</div>':'')+
        '<div>'+nbInline(c.pred)+'</div>'+
        (c.err?'<div>'+nbInline(c.err)+'</div>':'')+
      '</div>'
    ).join('')+'</div>';
  }
  if(math.steps?.length){
    html+='<div class="nb-m-steps">'+math.steps.map(([title,detail],i)=>
      '<div class="nb-m-step"><b>'+(i+1)+'</b><div><strong>'+esc(title)+'</strong><span>'+nbInline(detail)+'</span></div></div>'
    ).join('')+'</div>';
  }
  if(math.note)html+='<div class="nb-m-note">'+nbInline(math.note)+'</div>';
  return html+'</div>';
}

function nbGuide(text,math){
  const [question,...answer]=text.split('\n');
  const isMethod=!Array.isArray(math)&&math?.kind==='method';
  const tag=!Array.isArray(math)&&math?.model?' <span class="nb-math-tag">'+esc(math.model)+'</span>':'';
  const label=isMethod?'Cách xử lý &amp; thư viện':'Cơ sở toán học';
  return '<div class="nb-note"><strong>'+esc(question)+'</strong>'+
    answer.map(p=>'<p>'+esc(p)+'</p>').join('')+
    '<details class="nb-math'+(isMethod?' is-method':'')+'"><summary>'+label+tag+'</summary>'+
    nbMath(math)+'</details></div>';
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
