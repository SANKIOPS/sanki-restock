'use strict';
const {randomUUID,createHash}=require('node:crypto'),wf=require('./samast-rental-workflow');
function sameFloorIds(r,id){const rows=[...wf.list(r.tenancies).filter(wf.active).map(t=>({...t,tenancyId:t.id})),...wf.list(r.historicalRentRegister).filter(wf.active)],target=rows.find(t=>t.tenancyId===id),tenant=v=>String(v||'').toLowerCase().replace(/private|limited|\bpvt\b|\bltd\b/g,'').replace(/[^a-z0-9]/g,'').replace(/^amty$/,'amtyglobal'),floor=v=>String(v||'').toLowerCase().replace(/floor/g,'').replace(/(\d+)(st|nd|rd|th)/g,'$1').replace(/[^a-z0-9]/g,'');return new Set(!target||!floor(target.floor)?[id]:rows.filter(t=>tenant(t.tenant)===tenant(target.tenant)&&floor(t.floor)===floor(target.floor)).map(t=>t.tenancyId));}
const prior=(r,id,month)=>{const ids=sameFloorIds(r,id);return wf.list(r.tdsEvidence).filter(e=>wf.active(e)&&ids.has(e.tenancyId)&&e.month===month);},signature=rows=>createHash('sha256').update(JSON.stringify(rows)).digest('hex');
function submit(r,b,{actor,now,today}){
 wf.expected(r,b.tenancyId,b.month);const date=String(b.date||today),reference=String(b.reference||'').trim(),amount=wf.amount(b.amount);
 if(!/^\d{4}-\d{2}-\d{2}$/.test(date)||!Number.isFinite(Date.parse(date+'T00:00:00Z'))||new Date(date+'T00:00:00Z').toISOString().slice(0,10)!==date||date>today||!wf.proof(b.proof)||!reference||reference.length>200||amount<=0)throw Error('Enter the deposited amount, actual evidence date, government reference and proof.');
 const old=prior(r,b.tenancyId,b.month);if(old.length>1)throw Error('Multiple active TDS records exist for this floor/month. Review them before replacing evidence.');
 r.tdsSubmissions=wf.list(r.tdsSubmissions);if(r.tdsSubmissions.some(p=>sameFloorIds(r,b.tenancyId).has(p.tenancyId)&&p.month===b.month&&p.status==='pending'))throw Object.assign(Error('This floor/month already has TDS proof awaiting Owner approval.'),{status:409});
 const request={id:'TDS-REVIEW-'+randomUUID(),tenancyId:b.tenancyId,month:b.month,amount,proof:b.proof,reference,date,status:'pending',requestedBy:actor,requestedAt:now,previousSignature:signature(old)};r.tdsSubmissions.push(request);return request;
}
function decide(r,b,{actor,now,isOwner}){
 if(!isOwner)throw Object.assign(Error('Only the Owner can approve or reject TDS proof.'),{status:403});const p=wf.list(r.tdsSubmissions).find(p=>p.id===b.id&&p.status==='pending');if(!p||!['approve','reject'].includes(b.decision))throw Object.assign(Error('This TDS request is no longer pending. Refresh the report.'),{status:409});
 const reason=String(b.reason||'').trim();if(b.decision==='reject'&&reason.length<3)throw Error('Enter a reason for rejecting the proof.');
 if(b.decision==='approve'){
  const old=prior(r,p.tenancyId,p.month);if(signature(old)!==p.previousSignature)throw Object.assign(Error('Existing TDS evidence changed after submission. Reject this request and submit a fresh review.'),{status:409});
  r.tdsEvidence=wf.list(r.tdsEvidence);const value={proof:p.proof,reference:p.reference,amount:p.amount,status:'verified',date:p.date,approvedBy:actor,approvedAt:now,approvalId:p.id,submittedBy:p.requestedBy};
  if(old[0]){r.tdsEvidenceHistory=wf.list(r.tdsEvidenceHistory);r.tdsEvidenceHistory.push({...old[0],replacedAt:now,replacedBy:actor});Object.assign(old[0],value,{updatedBy:actor,updatedAt:now});}else r.tdsEvidence.push({id:'TDS-'+randomUUID(),tenancyId:p.tenancyId,month:p.month,...value,createdBy:actor,createdAt:now});
 }
 Object.assign(p,{status:b.decision==='approve'?'approved':'rejected',decidedBy:actor,decidedAt:now,decisionReason:reason});return p;
}
module.exports={submit,decide};
