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
    // The owner confirmed this separately received October balance on 15 Dec.
    // Keep the original register evidence and add only the identified bank receipt.
    if(row.id!=='HIST-RENT-2026-10-ONLY-SUPPLEMENTS-2'||row.actualReceived!==81000)return row;
    const manager=require('./samast-receipt-management');
    const receipt=(store.receipts||[]).find(r=>r.id==='REC-00219'&&r.tenancyId===row.tenancyId&&r.date==='2026-10-16'&&Number(r.amount)===6480&&manager.eligible(store,r));
    if(!receipt)return row;
    const parts=manager.portions(store,receipt);
    if(parts.security||parts.rows.some(p=>p.month!==row.month||p.tenancyId!==row.tenancyId))return row;
    return {...row,actualReceived:87480,receiptBreakdown:[
      {amount:81000,date:row.receivedDate,reference:row.id},
      {amount:6480,date:receipt.date,reference:receipt.id,account:receipt.account||'',bankReference:receipt.bankReconciliationEvidence?.reference||receipt.bankReference||'',bankDescription:receipt.bankReconciliationEvidence?.description||'',proof:receipt.proof||''}
    ]};
  });
}
module.exports={rows:validated,seedRows:()=>validated.map(row=>({...row})),forStoreMonths,validate};
