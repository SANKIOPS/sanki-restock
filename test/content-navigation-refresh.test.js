'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const publicFile=file=>fs.readFileSync(path.join(__dirname,'../public',file),'utf8');
const helper=publicFile('navigation-state.js');
function browser(url){
  const window={location:new URL(url),history:{state:{existing:'preserved'},replaceState(state,title,target){this.state=state;window.location=new URL(target,window.location);}}};
  const ctx=vm.createContext({window,URL,URLSearchParams,Date,console});vm.runInContext(helper,ctx);ctx.SankiNavigation=window.SankiNavigation;
  return ctx;
}
function section(file,start,end){const source=publicFile(file),a=source.indexOf(start),b=source.indexOf(end,a+start.length);assert.ok(a>=0&&b>a,start);return source.slice(a,b);}
test('content view and filters survive refresh without restoring drafts or unauthorized private views',()=>{
 const ctx=browser('https://example.test/content-production.html?contentView=postingplan&contentPlanAccount=Fashion&contentShow=all&contentAccount=Fashion&contentType=UGC&contentPeriod=custom&contentFrom=2026-12-03&contentTo=2026-12-15&contentSearch=top&contentUseFilter=active');
 const options=values=>values.map(value=>({value}));const controls={view:{value:'content'},show:{value:'post',options:options(['all','post','edit'])},contentPeriod:{value:'all',options:options(['all','today','custom'])},activityPeriod:{value:'today',options:options(['today','custom'])},useFilter:{value:'',options:options(['','active','not_used','previously_used'])}};for(const id of ['account','type','model','editorFilter','search','contentFrom','contentTo','activityFrom','activityTo'])controls[id]={value:''};
 ctx.$=id=>controls[id];ctx.state={permissions:{use:true,manage:true,postingOverview:true}};ctx.types=['UGC','Funny video','Gasolina'];ctx.contentKind='video';ctx.postingFocus='';
 vm.runInContext(section('content-production.js',' function restoreContentView(){',' async function load()'),ctx);ctx.restoreContentView();assert.equal(controls.view.value,'postingplan');assert.equal(controls.account.value,'Fashion');assert.equal(controls.type.value,'UGC');assert.equal(controls.contentFrom.value,'2026-12-03');assert.equal(controls.useFilter.value,'active');ctx.saveContentView();assert.equal(ctx.window.location.searchParams.get('contentPlanAccount'),'Fashion');
 ctx.window.SankiNavigation.set({contentView:'adsusage',contentEditor:'someone',contentUseFilter:'active'});ctx.state.permissions={use:false,manage:false,postingOverview:false};ctx.restoreContentView();assert.equal(controls.view.value,'content');assert.equal(controls.editorFilter.value,'');assert.equal(controls.useFilter.value,'');
 assert.doesNotMatch(section('content-production.js',' function restoreContentView(){',' async function load()'),/\.click\(|fetch\(|rawUrl|finalUrl|password|draft|revision/);
});

test('posting plan renders separate account rows and counts and remembers the selected account',()=>{
 const ctx=browser('https://example.test/content-production.html');const panel={innerHTML:'',querySelector(){return null;}};ctx.document={getElementById:()=>panel};ctx.e=v=>String(v??'');ctx.ctx={state:{permissions:{} }};ctx.planAccount='Femme';ctx.expanded=true;ctx.data={canPlan:false,rows:[{id:'a',account:'Femme',type:'UGC',date:'2026-12-05',time:'15:00',title:'Femme only',status:'To shoot'},{id:'b',account:'Fashion',type:'Gasolina',date:'2026-12-04',time:'18:00',title:'Fashion only',status:'Posted'}]};
 vm.runInContext(section('content-december-plan.js','function draw(){const panel=','window.ContentDecemberPlan='),ctx);ctx.draw();assert.match(panel.innerHTML,/0 posted · 1 remaining/);assert.match(panel.innerHTML,/Femme · UGC/);assert.doesNotMatch(panel.innerHTML,/Fashion · Gasolina/);ctx.planAccount='Fashion';ctx.draw();assert.match(panel.innerHTML,/1 posted · 0 remaining/);assert.match(panel.innerHTML,/Fashion · Gasolina/);assert.doesNotMatch(panel.innerHTML,/Femme · UGC/);assert.equal(ctx.window.location.searchParams.get('contentPlanAccount'),'Fashion');
});
