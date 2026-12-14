'use strict';
(() => {
  const $ = id => document.getElementById(id);
  const names = {overview:'总览',submit:'提交故障',task:'调查任务',evidence:'证据',analysis:'根因分析',report:'调查报告',history:'历史记录',system:'配置与健康'};
  const kinds = {logs:'日志',metrics:'指标',traces:'调用链',deployments:'部署记录',service:'服务信息'};
  const state = {token:'',system:null,project:'',task:'',view:null,history:[],report:'',busy:false,key:null};
  function node(tag, text, cls) {const el=document.createElement(tag); if(text!==undefined) el.textContent=String(text); if(cls) el.className=cls; return el;}
  function empty(id,text='暂无数据') {$(id).replaceChildren(node('div',text,'empty'));}
  function notice(text,error=false) {$('notice').textContent=text; $('notice').className=error?'error':'';}
  function status(text) {return node('span',text,'badge '+(text==='completed'?'good':text==='UNKNOWN'?'warn':['failed','cancelled'].includes(text)?'bad':''));}
  function date(us) {return typeof us==='number'?new Date(us/1000).toISOString():'未知';}
  function json(value) {return JSON.stringify(value??null,null,2);}
  function pairs(values) {const dl=node('dl'); for(const [key,value] of Object.entries(values)){dl.append(node('dt',key),node('dd',value??'未知'));} return dl;}
  function outcome(value) {return value==='insufficient_evidence'?'UNKNOWN · 证据不足':value==='root_cause_supported'?'来源回放支持根因':'尚无结论';}
  async function api(path,options={}) {
    const token=state.token; if(!token) throw Error('请先连接工作台');
    const controller=new AbortController(); const timer=setTimeout(()=>controller.abort(),15000);
    try {
      const response=await fetch(path,{...options,signal:controller.signal,cache:'no-store',headers:{'Authorization':'Bearer '+token,...(options.body?{'Content-Type':'application/json'}:{})}});
      if(token!==state.token) throw Error('会话已变更');
      if(!response.ok) {const messages={401:'令牌无效或已失效，请重新连接',403:'权限不足',404:'任务或项目不存在',409:'当前状态不允许此操作',429:'任务容量已满，请稍后重试',503:'存储暂时不可用'}; throw Error(messages[response.status]||'请求失败（HTTP '+response.status+'）');}
      return options.text?await response.text():await response.json();
    } catch(error) {if(error.name==='AbortError') throw Error('请求超时，请刷新核对任务状态后重试'); throw error;} finally {clearTimeout(timer);}
  }
  function taskPath(suffix='') {return '/tasks/'+encodeURIComponent(state.task)+suffix+'?project_id='+encodeURIComponent(state.project);}
  function route() {
    const [page,search]=(location.hash.slice(1)||'overview').split('?'); const params=new URLSearchParams(search||'');
    if(params.get('task')) state.task=params.get('task'); if(params.get('project')) state.project=params.get('project');
    const selected=names[page]?page:'overview'; $('title').textContent=names[selected];
    document.querySelectorAll('[data-page]').forEach(el=>el.hidden=el.dataset.page!==selected);
    document.querySelectorAll('nav a').forEach(el=>{el.classList.toggle('active',el.hash.slice(1).split('?')[0]===selected);});
    if(state.token && state.task && (!state.view || state.view.task_id!==state.task)) loadTask().catch(e=>notice(e.message,true));
  }
  function selectTask(id) {state.task=id;state.view=null;state.report='';location.hash='task?'+new URLSearchParams({task:id,project:state.project}); loadTask().catch(e=>notice(e.message,true));}
  function historyTable(id,rows) {
    if(!rows.length) return empty(id,'当前项目还没有调查任务');
    const table=node('table'), head=node('tr'); ['任务','状态','结论','提交时间（UTC）'].forEach(t=>head.append(node('th',t)));table.append(head);
    rows.forEach(row=>{const tr=node('tr'),td=node('td'),button=node('button',row.task_id);button.type='button';button.onclick=()=>selectTask(row.task_id);td.append(button);tr.append(td);const st=node('td');st.append(status(row.execution_status));tr.append(st,node('td',outcome(row.investigation_outcome)),node('td',date(row.accepted_at)));table.append(tr);});
    const wrap=node('div',undefined,'table-wrap');wrap.append(table);$(id).replaceChildren(wrap);
  }
  function renderSystem() {
    const info=state.system,h=info.health; $('connection').textContent=h.ready?'服务就绪':'服务未就绪';$('connection').className='badge '+(h.ready?'good':'warn');
    const stats=[['服务',h.ready?'就绪':'未就绪',h.runtime],['近期调查',state.history.length,'当前项目最近 100 项'],['活动任务',state.history.filter(r=>['queued','running'].includes(r.execution_status)).length,'后端当前状态'],['数据源验收','未验证','实时连接未由此 API 探测']];
    $('stats').replaceChildren(...stats.map(([a,b,c])=>{const el=node('article',undefined,'card');el.append(node('span',a),node('strong',b,'value'),node('span',c,'caption'));return el;}));
    $('overview-sources').replaceChildren(...info.sources.map(s=>pairs({[kinds[s.kind]]:'连接与只读身份未验证'})));
    $('overview-model').replaceChildren(pairs({'配置模型':info.model.name,'验证状态':info.model.status,'真实能力':'未验证','运行模式':h.mode}));
    $('system').replaceChildren(pairs({'服务就绪':h.ready,'运行状态':h.runtime,'错误代码':h.error,'运行模式':h.mode,'只读调查':h.read_only,'费用':h.cost,'配置模型':info.model.name,'模型验收':'未验证','已导入快照':info.snapshots.length}),node('h3','数据源连接'),node('pre',json(info.sources)),node('h3','已导入快照及来源身份'),node('pre',json(info.snapshots)));
  }
  function attemptTable(rows, outcomeField) {
    if (!rows.length) return node('p','尚无记录');
    const container=node('div',undefined,'table-scroll'), table=node('table'), head=node('tr');
    for (const label of ['尝试','动作','派发状态','结果','耗时（毫秒）','错误','清理状态']) head.append(node('th',label));
    table.createTHead().append(head);
    const body=table.createTBody();
    for (const row of rows) {
      const copy=body.insertRow();
      const elapsed=row.started_at!=null&&row.finished_at!=null?Math.round((row.finished_at-row.started_at)/1000):null;
      for (const value of [row.attempt_no,row.action_id,row.dispatch_state,row[outcomeField],elapsed,row.error_code,row.cleanup_state])
        copy.insertCell().textContent=value??'—';
    }
    container.append(table); return container;
  }
  function renderTask() {
    const v=state.view; if(!v){['task-summary','progress','evidence','analysis'].forEach(id=>empty(id,'请先从调查历史选择任务，或提交新故障'));$('report').textContent='尚未选择任务';$('cancel').disabled=true;return;}
    $('selected-task').textContent='任务 '+v.task_id;
    const elapsed=Math.max(0,((v.finished_at??Date.now()*1000)-v.accepted_at)/1000000).toFixed(1);
    $('task-summary').replaceChildren(status(v.execution_status),pairs({'调查结论':outcome(v.investigation_outcome),'任务 ID':v.task_id,'服务':v.incident_scope?.service,'环境':v.incident_scope?.environment,'时间窗口（微秒 UTC）':json(v.incident_scope?.time_window),'开始时间':date(v.accepted_at),'耗时（秒）':elapsed,'错误代码':v.error_code}));
    $('cancel').disabled=!['queued','running'].includes(v.execution_status);
    const events=v.events||[];
    const progress=$('progress');
    progress.replaceChildren(pairs({'当前记录':events.at(-1)?.event_type,'已记录事件':events.length,
      '工具尝试':v.tools.length,'模型尝试':v.models.length}));
    if ([...v.models,...v.tools].some(a=>a.dispatch_state==='unknown')) {
      progress.append(node('p','至少一次外部调用的结果无法确认。未确认不等于未执行，不能据此手动重试。','error'));
    }
    progress.append(node('h3','工具尝试'),attemptTable(v.tools,'execution_state'),
      node('h3','模型尝试'),attemptTable(v.models,'completion_state'),node('h3','预算结算'));
    if (!v.budget.length) progress.append(node('p','尚无已记录预算'));
    for (const balance of v.budget) progress.append(pairs({'资源':balance.resource,'上限':balance.limit_amount,
      '已结算':balance.settled_amount,'未结预留':balance.outstanding_reserved,'超限':balance.breached}));
    const detail=node('details');
    detail.append(node('summary','查看审计事件（按后端顺序）'),node('pre',json(events)));
    progress.append(detail);
    renderEvidence(); const body=v.report?.body?.body;
    if(!body){empty('analysis','尚无通过后端校验的报告；当前结论未知');}else{
      const area=$('analysis');area.replaceChildren(status(body.outcome==='insufficient_evidence'?'UNKNOWN':'来源回放支持'));
      area.append(node('p','置信度表示来源回放结构通过校验，不代表已在生产验证因果。'));
      for(const hypothesis of body.hypotheses||[]) area.append(node('h3',hypothesis.text),pairs({'支持证据':hypothesis.support_refs.join('\n'),'反证':hypothesis.counter_refs.join('\n'),'缺失证据':hypothesis.missing.join('\n')}));
      for(const root of body.supported_root_causes||[]) area.append(node('h3',root.cause_id),pairs({'置信度':root.confidence,'支持证据':root.support_refs.join('\n'),'反证':root.counter_refs.length?root.counter_refs.join('\n'):'未引用反证','验证过程引用':root.verification_refs.join('\n')}));
      area.append(node('h3','缺失证据与限制'),node('pre',json({missing_evidence:body.missing_evidence,limitations:body.limitations,validation:v.report.validation})));
    }
    $('report').textContent=state.report||'报告正在加载或尚未生成';
  }
  function renderEvidence() {
    if(!state.view) return empty('evidence','请先选择任务');
    const filter=$('evidence-kind').value; const rows=state.view.evidence.filter(e=>{try{return filter==='all'||JSON.parse(e.content).kind===filter;}catch{return filter==='all'||filter===e.source_kind;}});
    if(!rows.length) return empty('evidence','没有符合筛选条件的已取得证据');
    $('evidence').replaceChildren(...rows.map(e=>{const article=node('article',undefined,'evidence-item');article.append(node('h3',e.evidence_id),pairs({'来源':e.source_path,'项目 / 快照':e.project_id+' / '+e.snapshot_id,'服务身份与时间范围':json(e.evidence_scope),'范围适用性':e.applicability,'取得时间':date(e.acquired_at),'工具尝试':e.tool_attempt_id,'来源 SHA256':e.source_hash}),node('pre',e.content));return article;}));
  }
  async function loadTask() {
    if(!state.task) return renderTask(); const task=state.task,project=state.project;
    const [view,report]=await Promise.all([api(taskPath()),api(taskPath('/report'),{text:true})]);
    if(task!==state.task||project!==state.project) return;
    state.view=view;state.report=report;renderTask();
  }
  async function refresh() {
    if(!state.token||state.busy) return;state.busy=true;$('refresh').disabled=true;notice('正在加载后端状态…');
    try {
      const info=await api('/system');state.system=info;
      const projects=[...new Set(info.snapshots.map(s=>s.project_id))]; if(!projects.includes(state.project))state.project=projects[0]||'';
      $('project').replaceChildren(...projects.map(p=>{const o=node('option',p);o.value=p;return o;}));$('project').value=state.project;
      const alias=$('snapshot').value;$('snapshot').replaceChildren(...info.snapshots.filter(s=>s.project_id===state.project).map(s=>{const o=node('option',s.alias);o.value=s.alias;return o;}));if([...$('snapshot').options].some(o=>o.value===alias))$('snapshot').value=alias;
      state.history=state.project?await api('/tasks?'+new URLSearchParams({project_id:state.project,limit:'100'})):[];
      renderSystem();historyTable('history',state.history);historyTable('recent',state.history.slice(0,8));await loadTask();
      $('workspace').hidden=false;$('login').hidden=true;$('updated').textContent='刷新于 '+new Date().toLocaleTimeString();notice('');
    }catch(e){notice(e.message,true);}finally{state.busy=false;$('refresh').disabled=false;}
  }
  $('login-form').onsubmit=async e=>{e.preventDefault();state.token=$('token').value;$('token').value='';await refresh();};
  $('logout').onclick=()=>{state.token='';state.view=null;state.system=null;state.report='';state.history=[];state.task='';$('workspace').hidden=true;$('login').hidden=false;$('connection').textContent='未连接';notice('会话已断开');};
  $('project').onchange=()=>{state.project=$('project').value;state.task='';state.view=null;state.report='';state.key=null;location.hash=location.hash.split('?')[0];refresh();};
  $('refresh').onclick=refresh;$('evidence-kind').onchange=renderEvidence;
  $('incident-form').oninput=()=>{state.key=null;};
  $('incident-form').onsubmit=async e=>{e.preventDefault();const form=e.currentTarget,button=form.querySelector('button');button.disabled=true;
    try {const data=new FormData(form),start=Date.parse(data.get('start')+'Z')*1000,end=Date.parse(data.get('end')+'Z')*1000;if(!Number.isSafeInteger(start)||!Number.isSafeInteger(end)||start>=end)throw Error('开始时间必须早于结束时间');
      state.key=state.key||crypto.randomUUID();const result=await api('/events',{method:'POST',body:json({project_id:state.project,snapshot:$('snapshot').value,incident:data.get('incident'),idempotency_key:state.key,time_window:[start,end],incident_scope:{service:data.get('service'),environment:data.get('environment')||null}})});
      notice('已接纳调查任务');selectTask(result.task_id);state.key=null;
    }catch(error){notice(error.message,true);}finally{button.disabled=false;}};
  $('cancel').onclick=async()=>{if(!state.task)return;$('cancel').disabled=true;try{await api(taskPath('/cancel'),{method:'POST'});notice('取消请求已送达，等待后端确认终态');await loadTask();}catch(e){notice(e.message,true);}};
  $('copy-report').onclick=async()=>{try{if(!state.report)throw Error('请先选择任务并加载报告');await navigator.clipboard.writeText(state.report);notice('报告已复制');}catch(e){notice('无法复制；可选择报告文本或导出 Markdown',true);}};
  $('export-report').onclick=()=>{if(!state.report)return notice('请先加载报告',true);const url=URL.createObjectURL(new Blob([state.report],{type:'text/markdown;charset=utf-8'}));const a=node('a');a.href=url;a.download='investigation-'+state.task+'.md';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);};
  window.addEventListener('hashchange',route);route();renderTask();
  setInterval(()=>{if(state.token&&state.view&&['queued','running'].includes(state.view.execution_status))refresh();},4000);
})();
