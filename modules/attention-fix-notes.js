'use strict';
const {randomUUID}=require('node:crypto'),wf=require('./samast-rental-workflow');
function register(router,{loadStore,saveStore,isOwner,audit,clock,access}){
 const wrap=fn=>(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});try{fn(req,res);}catch(e){res.status(e.status||400).json({success:false,error:e.message});}};
 router.get('/api/expenses/rentals/attention-fixes',wrap((req,res)=>res.json({success:true,requests:wf.list(loadStore().attentionFixNotes),canApprove:isOwner(req)})));
 router.post('/api/expenses/rentals/attention-fixes',wrap((req,res)=>{
  const s=structuredClone(loadStore()),b=req.body||{},issue=b.issue||{},reason=String(b.reason||'').trim(),proof=String(b.proof||'');
  if(typeof issue.id!=='string'||!issue.id||issue.id.length>500||reason.length<10||reason.length>2000||proof&&!wf.proof(proof))throw Error('Choose an attention entry, enter a reason of 10–2,000 characters and attach valid proof if available.');
  const snapshot={};for(const k of ['id','kind','party','month','date','category','account','sourceId','issue'])snapshot[k]=String(issue[k]||'').slice(0,500);snapshot.amount=issue.amount==null?null:Number(issue.amount);if(snapshot.amount!=null&&!Number.isFinite(snapshot.amount))throw Error('The issue amount is invalid.');
  s.attentionFixNotes=wf.list(s.attentionFixNotes);if(s.attentionFixNotes.some(q=>q.status==='pending'&&q.issue.id===snapshot.id))throw Error('This entry already has a reason awaiting Owner approval.');
  const q={id:'ATTENTION-FIX-'+randomUUID(),issue:snapshot,reason,proof,status:'pending',requestedBy:req.user.username,requestedAt:clock().toISOString(),effect:'Explanation only; no bank balance, payment, rent charge or tax amount changes.'};s.attentionFixNotes.push(q);audit(s,req,'ATTENTION_FIX_REQUESTED','attention',q.id,{after:q});saveStore(s);res.status(202).json({success:true,request:q});
 }));
 router.post('/api/expenses/rentals/attention-fixes/decision',wrap((req,res)=>{
  if(!isOwner(req))return res.status(403).json({success:false,error:'Only the Owner can approve attention explanations.'});const s=structuredClone(loadStore()),b=req.body||{},q=wf.list(s.attentionFixNotes).find(q=>q.id===b.id&&q.status==='pending');if(!q||!['approve','reject'].includes(b.decision))throw Error('Choose a pending request and a valid decision.');q.status=b.decision==='approve'?'approved':'rejected';q.decidedBy=req.user.username;q.decidedAt=clock().toISOString();q.decisionReason=String(b.reason||'').slice(0,2000);audit(s,req,'ATTENTION_FIX_'+q.status.toUpperCase(),'attention',q.id,{after:q});saveStore(s);res.json({success:true,request:q});
 }));
}
module.exports={register};
