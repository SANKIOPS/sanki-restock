'use strict';

// Immutable, Owner-provided rent-register facts that predate the live
// tenancy workflow.  These rows are reporting evidence only: they do not
// create a bank movement, change a receipt classification or alter a live
// tenancy agreement.
const rows=[
  {id:'HIST-RENT-2026-08-FRAGANOTE-3',month:'2026-08',chargeDate:'2026-08-15',tenant:'Fraganote',floor:'3rd',gstin:'07AAGCF1460N1ZG',baseRent:79800,cgst:7182,sgst:7182,totalGst:14364,grossAmount:94164,tds:7980,netRent:86184,actualReceived:99792,receivedDate:'2026-08-04'},
  {id:'HIST-RENT-2026-08-FRAGANOTE-1',month:'2026-08',chargeDate:'2026-08-15',tenant:'Fraganote',floor:'Upper Ground',gstin:'07AAGCF1460N1ZG',baseRent:105000,cgst:9450,sgst:9450,totalGst:18900,grossAmount:123900,tds:10500,netRent:113400,actualReceived:99792,receivedDate:'2026-08-17'},
  {id:'HIST-RENT-2026-08-LUJ-O-FAB-2',month:'2026-08',chargeDate:'2026-08-31',tenant:'Luj O Fab',floor:'1st',gstin:'07AALFL8526H1ZZ',baseRent:93712,cgst:8434.08,sgst:8434.08,totalGst:16868.16,grossAmount:110580.16,tds:9371.2,netRent:101208.96,actualReceived:96390,receivedDate:'2026-08-13'},
  {id:'HIST-RENT-2026-08-LUJ-O-FAB-BASEMENT',month:'2026-08',chargeDate:'2026-08-31',tenant:'Luj O Fab',floor:'Basement',gstin:'07AALFL8526H1ZZ',baseRent:69500,cgst:6255,sgst:6255,totalGst:12510,grossAmount:82010,tds:6950,netRent:75060,actualReceived:75060,receivedDate:'2026-08-16'},
  {id:'HIST-RENT-2026-08-AMTY-4',month:'2026-08',chargeDate:'2026-08-31',tenant:'AMTY',floor:'4th',gstin:'07BCGPN2816N1ZA',baseRent:83790,cgst:7541.1,sgst:7541.1,totalGst:15082.2,grossAmount:98872.2,tds:8379,netRent:90493.2,actualReceived:90493.2,receivedDate:'2026-08-17'},
  {id:'HIST-RENT-2026-10-ONLY-SUPPLEMENTS-2',month:'2026-10',chargeDate:'2026-10-31',tenant:'Only Supplements',floor:'2nd',gstin:'07AGOPL0848B2ZH',baseRent:81000,cgst:7290,sgst:7290,totalGst:14580,grossAmount:95580,tds:8100,netRent:87480,actualReceived:81000,receivedDate:'2026-10-12',tenancyId:'sheet-second'}
];

const money=value=>Math.round((Number(value)||0)*100)/100;
function validate(row){
  const fail=message=>{throw Error('Invalid historical SAMAST rent row '+row.id+': '+message);};
  if(!/^\d{4}-\d{2}$/.test(row.month)||!row.chargeDate.startsWith(row.month))fail('charge month does not match');
  if(!row.receivedDate||!row.tenant||!row.floor||!row.gstin)fail('required evidence is missing');
  if(money(row.cgst+row.sgst)!==money(row.totalGst))fail('CGST + SGST does not equal total GST');
  if(money(row.baseRent+row.totalGst)!==money(row.grossAmount))fail('base rent + GST does not equal total amount');
  if(money(row.grossAmount-row.tds)!==money(row.netRent))fail('total amount - TDS does not equal net rent');
  return Object.freeze({...row,tenancyId:row.tenancyId||'historical-'+row.id.toLowerCase(),source:'Owner-provided SAMAST rent register',historicalRegister:true});
}

const validated=Object.freeze(rows.map(validate));
function forStoreMonths(store,months){
  const saved=store&&store.rentals&&store.rentals.historicalRentRegister;
  return (Array.isArray(saved)?saved:[]).map(validate).filter(row=>months.includes(row.month)).map(row=>{
    // Owner-confirmed floor labels correct the imported historical evidence only.
    // Keep stable IDs and original source labels; current tenancy agreements are untouched.
    const correctedFloor=({'HIST-RENT-2026-08-FRAGANOTE-1':'Upper Ground','HIST-RENT-2026-08-LUJ-O-FAB-2':'1st'})[row.id];
    if(correctedFloor)row={...row,...(row.floor!==correctedFloor?{sourceFloor:row.floor}:{}),floor:correctedFloor,...(row.id==='HIST-RENT-2026-08-LUJ-O-FAB-2'?{linkedTenancyId:'sheet-first'}:{})};
    // Owner correction, 29 Dec 2026: October receipts are recorded in bank
    // reconciliation (REC-00218 / REC-00219). Keep the agreed charge, but
    // never manufacture an additional cash receipt from the old register.
    if(row.id==='HIST-RENT-2026-10-ONLY-SUPPLEMENTS-2')return {...row,actualReceived:0,receiptBreakdown:[],receiptSupersededBy:'Bank-reconciled receipts; Owner requested removal of manual duplicate'};
    // Later bank receipts can settle an old register charge. Keep the original
    // evidence intact and append only explicit, active source-linked applications.
    const manager=require('./samast-receipt-management'),r=store.rentals||{},supplements=[];
    for(const a of r.allocations||[]){
      if(a.historicalRegisterId!==row.id||!['receipt','credit'].includes(a.kind)||a.reversedAt||a.voidedAt||a.accountingExcluded)continue;
      const credit=a.kind==='credit'?(r.credits||[]).find(c=>c.id===a.creditId&&!c.reversedAt&&!c.voidedAt):null;
      const receipt=(store.receipts||[]).find(x=>x.id===(a.kind==='credit'?credit?.receiptId:a.receiptId));
      if(!receipt||!manager.eligible(store,receipt)||!(Number(a.amount)>0))continue;
      supplements.push({amount:money(a.amount),date:receipt.date,reference:receipt.id,account:receipt.account,bankReference:receipt.bankReconciliationEvidence?.reference||'',bankDescription:receipt.bankReconciliationEvidence?.description||'',proof:receipt.proof||'',allocationId:a.id});
    }
    if(supplements.length){const original=row.receiptBreakdown||[{amount:row.actualReceived,date:row.receivedDate,reference:row.id}];return {...row,receiptBreakdown:[...original,...supplements].sort((a,b)=>a.date.localeCompare(b.date)),actualReceived:money(original.concat(supplements).reduce((n,p)=>n+p.amount,0))};}
    return row;
  });
}
module.exports={rows:validated,seedRows:()=>validated.map(row=>({...row})),forStoreMonths,validate};
