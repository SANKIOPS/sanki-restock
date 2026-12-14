'use strict';
const money=n=>Math.round(Number(n||0)*100)/100;
// Read-only report cut-off. Payroll and its bank payments are never edited.
function periodRows(salary,month,from,to){
 const compute=require('./salary')._computeMonth,last=new Date(Date.UTC(+month.slice(0,4),+month.slice(5,7),0)).getUTCDate(),first=month+'-01',end=month+'-'+last,lo=from>first?from:first,hi=to<end?to:end;
 if(lo>hi)return [];
 const full=compute(salary,month);if(lo===first&&hi===end)return full.map(r=>({...r,periodAmount:r.salaryAmt,periodBasis:'Payroll for the full month',estimated:false}));
 const mo=salary.months?.[month]||{},div=Number(salary.divisor)||30;
 function cumulative(emp,day){
  if(day<1)return 0;
  const rows=Object.fromEntries(Object.entries(mo.rows||{}).map(([id,row])=>{const next={...row};for(const key of ['paidDays','historicalPaidDays','sheetPaidDaysOverride','finalSalaryAmount','salaryAdjustment'])delete next[key];return[id,next];}));
  const attendance=Object.fromEntries(Object.entries(mo.attendance||{}).map(([id,marks])=>[id,Object.fromEntries(Object.entries(marks||{}).filter(([d])=>Number(d)<=day))]));
  const copy={...salary,months:{...salary.months,[month]:{...mo,rows,attendance}}};return Number(compute(copy,month).find(r=>r.id===emp.id)?.salaryAmt||0);
 }
 return full.map(row=>{
  const employee=salary.employees[row.id]||{},stored=mo.rows?.[row.id]||{},marks=mo.attendance?.[row.id]||{},dated=Object.values(marks).some(mark=>['P','H','A','WO','PL','L'].includes(mark)),overridden=(['historicalPaidDays','sheetPaidDaysOverride','finalSalaryAmount'].some(key=>stored[key]!=null)||Number(stored.salaryAdjustment||0)!==0);
  const start=employee.joiningDate&&employee.joiningDate>lo?employee.joiningDate:lo,finish=employee.lastWorkingDate&&employee.lastWorkingDate<hi?employee.lastWorkingDate:hi;
  if(start>finish)return {...row,periodAmount:0,estimated:false,periodBasis:'Outside employment dates'};
  if(dated&&!overridden){const amount=money(cumulative(row,+finish.slice(8))-cumulative(row,+start.slice(8)-1));return {...row,periodAmount:amount,estimated:false,periodBasis:'Payroll attendance from '+start+' to '+finish};}
  const days=Math.round((Date.parse(finish)-Date.parse(start))/86400000)+1,hasSummary=Number(row.salaryAmt)>0&&(mo.finalized||overridden),amount=hasSummary?Number(row.salaryAmt)*days/last:Number(row.salary||0)*Math.min(days,div)/div;
  return {...row,periodAmount:money(amount),estimated:true,periodBasis:hasSummary?'Monthly payroll prorated for '+start+' to '+finish:'Salary estimate for '+start+' to '+finish+'; attendance not entered'};
 });
}
module.exports={periodRows};
