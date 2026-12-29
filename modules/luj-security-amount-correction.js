'use strict';
const key='owner-luj-basement-security-199000-to-99000-2026-12-29';
function apply(store,now){
 if(store.oneTimeMigrations?.[key])return false;
 const r=store.rentals,t=r?.tenancies?.find(t=>t.id==='sheet-basement'&&/luj/i.test(t.tenant||''));if(!t)return false;
 const deposits=(r.deposits||[]).filter(d=>!d.reversedAt&&!d.voidedAt&&d.tenancyId===t.id&&['source-security-lujo-basement-2025-08-20','source-security-lujo-basement-2025-08-20-balanced'].includes(d.id)&&d.date==='2025-08-20'&&d.source==='owner_security_sheet_2026_11_24'&&!d.receiptId);
 if(deposits.length!==1||![199000,99000].includes(Number(deposits[0].amount)))return false;
 const deposit=deposits[0],before=Number(deposit.amount),preview=structuredClone(r);preview.deposits.find(d=>d.id===deposit.id).amount=99000;
 if(!require('./rental-register').securityTimelineValid(preview,t.id))throw Error('Correcting Luj security would leave a dated security settlement underfunded. Review dependent settlements first.');
 const correction={at:now,by:'owner instruction',reason:'Owner confirmed the 20 August 2025 security entry is ₹99,000, not ₹1,99,000.',before:{amount:before},after:{amount:99000}};
 if(before!==99000){deposit.correctionHistory=[...(deposit.correctionHistory||[]),correction];deposit.amount=99000;deposit.reason='Owner-corrected historical security · Luj O Fab · ₹99,000';deposit.correctedAt=now;deposit.correctedBy='owner instruction';}
 if(t.source){t.sourceCorrectionHistory=[...(t.sourceCorrectionHistory||[]),{...correction,before:structuredClone(t.source)}];t.source.security=120000;t.source.securityDeposits=(t.source.securityDeposits||[]).map(d=>d.id==='source-security-lujo-basement-2025-08-20'?{...d,amount:99000}:d);}
 r.activity=r.activity||[];r.activity.push({at:now,by:'owner instruction',action:'luj_basement_security_amount_correction',tenancyId:t.id,detail:correction.reason,before:before,after:99000,depositId:deposit.id});r.revision=Number(r.revision||0)+1;
 store.oneTimeMigrations=store.oneTimeMigrations||{};store.oneTimeMigrations[key]={appliedAt:now,depositId:deposit.id,before,after:99000,authorization:'Owner instruction in chat on 29 December 2026',bankRecordsChanged:false};return true;
}
module.exports={apply,key};
