'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{}),money=n=>Math.round(Number(n||0)*100)/100;
const active=x=>x&&!x.voidedAt&&!x.reversedAt&&!x.deletedAt&&!x.accountingExcluded&&x.active!==false&&!['pending','rejected','cancelled','canceled','void','voided','deleted'].includes(x.status);
function build(store,{from,to,today=to,entries=[],costs=[],salary={}}){
 const rows=[],review=[],inRange=date=>date>=from&&date<=to;
 // Receipt entries already respect bank finalization, saved rent allocations and
 // historical evidence. Expected charges and unused tenant credits are absent.
 for(const e of entries.filter(e=>['rent','rent_unassigned'].includes(e.profitKind)&&!e.securityApplied&&inRange(e.date))){
  if(e.profitKind==='rent_unassigned'||/^Unassigned rent estimate/.test(e.calculationSource||'')){review.push({id:e.sourceReceiptId||e.id,date:e.date,amount:e.received,reason:'Choose the rent allocation before finalizing profit.'});continue;}
  const represented=money(e.baseRent+e.gst-e.tds),covered=Math.min(Number(e.received||0),Math.max(0,represented)),factor=represented>0?Math.min(1,covered/represented):0,base=money(Number(e.baseRent||0)*(Math.abs(represented-covered)<=.01?1:factor));
  rows.push({...e,baseRent:base,expense:0,salary:0,profit:base,recognition:'receipt_date',calculationSource:'Base rent covered by actual receipt; GST and TDS separate'});
 }
 const r=store.rentals||{};
 for(const a of list(r.allocations).filter(a=>active(a)&&a.kind==='security'&&a.approvalId&&a.date<=today)){
  const request=list(r.securitySetoffRequests).find(q=>q.id===a.approvalId);if(request&&request.status!=='approved')continue;
  const invoice=list(r.invoices).find(i=>active(i)&&i.id===a.invoiceId),t=list(r.tenancies).find(t=>t.id===a.tenancyId);if(!invoice||!/^\d{4}-\d{2}$/.test(invoice.month))continue;
  const date=invoice.month+'-01';if(!inRange(date))continue;
  const net=Number(invoice.bankDue)||money(Number(invoice.baseRent)+Number(invoice.cgst||0)+Number(invoice.sgst||0)-Number(invoice.tds||0));if(!(net>0)||!(a.amount>0))continue;const fraction=Math.min(1,Number(a.amount)/net),base=money(Number(invoice.baseRent)*fraction),tds=money(Number(invoice.tds??(Number(invoice.baseRent)*Number(t?.tds||0)/100))*fraction),gst=money(Math.min(Number(a.amount),net)-base+tds);
  rows.push({id:a.id+'/PROFIT',reference:a.id,date,rentMonth:invoice.month,recordedDate:a.date,approvedAt:request?.decidedAt||request?.approvedAt||a.createdAt||'',approvalId:a.approvalId,kind:'security_adjustment',profitKind:'rent',tenant:t?.tenant||'',floor:t?.floor||'',tenancyId:a.tenancyId,description:a.reason,baseRent:base,gst,tds,received:0,securityApplied:a.amount,expense:0,salary:0,profit:base,recognition:'approved_security_rent_month',calculationSource:'Approved security set-off recognized in '+invoice.month+'; recorded '+a.date+'; no bank receipt'});
 }
 const linked=list(salary.salaryPayments).filter(active).map(p=>p.linkedLedgerEntryId).filter(Boolean),seen=new Set();
 // The tested paid-cost feed includes finalized payroll payments and handles
 // linked expense/payroll records once. Payroll earnings are never synthesized.
 for(const c of costs){
  if(!inRange(c.date)||seen.has(c.id)||!Number.isFinite(Number(c.expenses))||!Number(c.expenses))continue;seen.add(c.id);
  if(store.expenses?.[String(c.id).split('/')[0]]?.securityRefund)continue;
  const tax=require('./samast-profit').taxKind(c),isSalary=c.kind==='salary'||linked.some(id=>c.id===id||String(c.id).startsWith(id+'/'))||/\bsalar(?:y|ies)\b/i.test(c.category||'');
  if(tax){const existing=entries.find(e=>e.id===c.id);const amount=money(Number(existing?.gstLateFee||0)+Number(existing?.gstInterest||0));if(amount)rows.push({...c,baseRent:0,expense:amount,salary:0,profit:-amount,profitKind:'expense',recognition:'payment_date',calculationSource:'GST late fee / interest actually paid; GST principal excluded'});continue;}
  const amount=money(c.expenses);rows.push({...c,baseRent:0,expense:isSalary?0:amount,salary:isSalary?amount:0,profit:-amount,profitKind:isSalary?'salary':'expense',recognition:'payment_date',calculationSource:isSalary?'Salary actually paid on '+c.date:'Expense actually paid on '+c.date});
 }
 const sum=(items,k)=>money(items.reduce((n,e)=>n+Number(e[k]||0),0)),total=items=>({baseRent:sum(items,'baseRent'),expense:sum(items,'expense'),salary:sum(items,'salary'),profit:sum(items,'profit'),bankReceived:sum(items,'received'),securityApplied:sum(items,'securityApplied')});
 const months=[];for(let month=from.slice(0,7);month<=to.slice(0,7);){const values=total(rows.filter(e=>e.date.startsWith(month)));months.push({month,...values,profit:review.some(e=>e.date.startsWith(month))?null:values.profit});const next=new Date(month+'-01T00:00:00Z');next.setUTCMonth(next.getUTCMonth()+1);month=next.toISOString().slice(0,7);}
 const totals=total(rows);if(review.length)totals.profit=null;
 return {from,to,knownThrough:today,basis:'Profit = base rent covered by actual receipts on their bank dates + approved security rent set-offs in the rent month settled − expenses and salaries on their actual payment dates. Unpaid rent, unpaid costs, GST principal, unused security, advances and transfers are excluded.',totals,months,review,entries:rows.sort((a,b)=>b.date.localeCompare(a.date)||a.id.localeCompare(b.id))};
}
module.exports={build};
