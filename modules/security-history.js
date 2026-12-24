'use strict';
const fs=require('fs');
const readline=require('readline');
function kind(row) {
  if(row.action!=='APP_ACTIVITY') return 'security';
  if(row.path==='/api/daily-sop/reminders')return 'background';
  if(['GET','HEAD'].includes(row.method) && /\/photo\/|\/bank-statements\/file\//.test(row.path||'')) return 'files';
  if(/export|download/.test(row.path||''))return 'files';
  return 'changes';
}
function dayRange(day) {
  if(!day)return null;
  if(!/^\d{4}-\d{2}-\d{2}$/.test(day))throw Error('Choose a valid date.');
  const start=Date.parse(day+'T00:00:00+05:30');
  if(!Number.isFinite(start)||new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Kolkata'}).format(new Date(start))!==day)throw Error('Choose a valid date.');
  return [start,start+86400000];
}
function predicate({username='',day='',view='security',search=''}={}) {
  const user=username.toLowerCase(),range=dayRange(day),words=String(search).toLowerCase().split(/\s+/).filter(Boolean);
  return row=>{
    if(user&&String(row.username||'').toLowerCase()!==user)return false;
    if(view!=='all'&&kind(row)!==view)return false;
    const at=Date.parse(row.at);if(range&&(!Number.isFinite(at)||at<range[0]||at>=range[1]))return false;
    if(!words.length)return true;
    const hay=JSON.stringify(row).toLowerCase();return words.every(word=>hay.includes(word));
  };
}
function matches(row,filters){return predicate(filters)(row);}
function page(logPath,filters={},before) {
  let records=[],nextBefore=null;const match=predicate(filters);
  try {
    const fd=fs.openSync(logPath,'r');
    try {
      const size=fs.fstatSync(fd).size,requested=Number(before);
      const end=before!==undefined&&Number.isSafeInteger(requested)&&requested>=0?Math.min(size,requested):size;
      const start=Math.max(0,end-4*1024*1024),buffer=Buffer.alloc(end-start);
      fs.readSync(fd,buffer,0,buffer.length,start);
      const skipped=start?buffer.indexOf(10)+1:0;
      let byte=start+skipped;const firstComplete=byte;
      for(const line of buffer.subarray(skipped).toString('utf8').split('\n')) {
        const cursor=byte;byte+=Buffer.byteLength(line)+1;
        if(!line)continue;
        try{const row=JSON.parse(line);if(match(row))records.push({row:{...row,eventKind:kind(row)},cursor});}catch{/* Ignore an interrupted log line. */}
      }
      records.reverse();
      if(records.length>500){records=records.slice(0,500);nextBefore=records.at(-1).cursor;}
      else if(start>0)nextBefore=firstComplete;
    }finally{fs.closeSync(fd);}
  }catch(e){if(e.code!=='ENOENT')throw e;}
  return {rows:records.map(x=>x.row),nextBefore};
}
async function summary(logPath,store,username,day) {
  const range=dayRange(day);if(!range)throw Error('Choose a date.');
  let coverageStart=null,coverageEnd=null,signInCount=0,activityCount=0,earlierSessionActivity=0;
  const logins=[],sources={},counts={files:0,changes:0,security:0,background:0};
  try {
    const stream=fs.createReadStream(logPath,{encoding:'utf8'}),lines=readline.createInterface({input:stream,crlfDelay:Infinity});
    for await(const line of lines){
      let row;try{row=JSON.parse(line);}catch{continue;}
      const at=Date.parse(row.at);if(!Number.isFinite(at))continue;
      coverageStart=coverageStart===null?at:Math.min(coverageStart,at);coverageEnd=coverageEnd===null?at:Math.max(coverageEnd,at);
      if(String(row.username||'').toLowerCase()!==username.toLowerCase()||at<range[0]||at>=range[1])continue;
      const k=kind(row);counts[k]++;
      if(['LOGIN_SUCCESS','OWNER_RECOVERY_LOGIN'].includes(row.action)){signInCount++;logins.push({at:row.at,ip:row.ip,ipVerified:row.ipVerified,userAgent:row.userAgent,auth:row.auth||null,action:row.action});}
      if(row.action==='APP_ACTIVITY'){
        activityCount++;const source=row.auth?.source||'not_recorded';sources[source]=(sources[source]||0)+1;
        if(['recorded_session','legacy_session'].includes(source)&&Number(row.auth?.issuedAt)<range[0])earlierSessionActivity++;
      }
    }
  }catch(e){if(e.code!=='ENOENT')throw e;}
  const user=store.users.find(u=>String(u.username).toLowerCase()===username.toLowerCase());
  const sessions=Object.entries(store.loginSecurity?.sessions||{}).filter(([,s])=>String(s.username).toLowerCase()===username.toLowerCase())
    .map(([id,s])=>({reference:id.slice(0,16),createdAt:s.createdAt,expiresAt:s.expires,active:!!user&&s.expires>Date.now()&&s.version===(user?.sessionVersion||0)&&!user?.disabled,ip:s.ip,ipVerified:s.ipVerified,userAgent:s.userAgent}));
  logins.sort((a,b)=>Date.parse(b.at)-Date.parse(a.at));
  const conclusion=signInCount?'new_login_recorded':earlierSessionActivity?'earlier_session_observed':activityCount?'sign_in_time_unknown':'no_recorded_activity';
  return {username,day,conclusion,signInCount,activityCount,earlierSessionActivity,counts,sources,logins:logins.slice(0,50),sessions,
    coverageStart:coverageStart===null?null:new Date(coverageStart).toISOString(),coverageEnd:coverageEnd===null?null:new Date(coverageEnd).toISOString(),
    note:'An absent login event does not prove an old session: logging may have started later, and older shared logins were not separately recorded. An account name identifies credentials, not a person.'};
}
module.exports={kind,dayRange,matches,page,summary};
