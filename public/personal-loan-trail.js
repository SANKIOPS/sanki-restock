'use strict';
(function(root,factory){
  const api=factory();
  if(typeof module==='object'&&module.exports)module.exports=api;
  if(root)root.PersonalLoanTrail=api;
})(typeof globalThis==='object'?globalThis:this,function(){
  const amount=value=>Math.round((Number(value)||0)*100)/100;
  const text=value=>String(value||'').trim();

  function purpose(entry,pool,businessIds,repaymentIds,loanIds){
    const kind=text(entry.kind).toLowerCase(),entity=text(entry.entity).toUpperCase();
    if(loanIds.has(text(entry.id)))return 'Loan principal received';
    if(businessIds.has(text(entry.id)))return 'Verified transfer to '+text(pool.owner||'business');
    if(repaymentIds.has(text(entry.id))||kind==='loan_repayment')return 'Loan payment';
    if(kind.includes('expense')||['purchase','salary_advance','salary_payment','incentive_payment','sales_refund','reimbursement','vendor_advance'].includes(kind))return 'Recorded '+(entity||'PERSONAL')+' '+kind.replaceAll('_',' ');
    if(kind.includes('transfer'))return (Number(entry.debit)||0)>0?'Other recorded transfer out':'Other recorded transfer in';
    if((Number(entry.credit)||0)>0)return 'Other credit recorded in the ledger';
    return 'Other recorded '+(kind||'account')+' movement';
  }

  function build(ledger,pool){
    if(!ledger||!Array.isArray(ledger.entries))throw Error('The account ledger did not return a usable transaction trail.');
    const loanIds=new Set((pool.loanIds||[]).map(text).filter(Boolean));
    if(!loanIds.size)for(const event of pool.events||[])if(event.kind==='loan_received')loanIds.add(text(event.id));
    const businessIds=new Set((pool.events||[]).filter(event=>event.kind==='business_transfer').map(event=>text(event.id)));
    const repaymentIds=new Set((pool.events||[]).filter(event=>event.kind==='principal_repaid').map(event=>text(event.id)));
    // The account-ledger endpoint deliberately returns newest first. Reversing
    // it preserves its own reconciled same-day order and running balances.
    const chronological=ledger.entries.filter(entry=>entry&&entry.kind!=='opening'&&text(entry.id)!=='OPENING').slice().reverse();
    const firstLoanIndex=chronological.findIndex(entry=>loanIds.has(text(entry.id)));
    if(firstLoanIndex<0)throw Error('The recorded loan receipt was not found in '+text(pool.account)+' for this period.');
    const rows=chronological.slice(firstLoanIndex),first=rows[0];
    if(!Number.isFinite(Number(first.balance)))throw Error('The loan receipt has no verified running balance.');
    const opening=amount(Number(first.balance)-Number(first.credit||0)+Number(first.debit||0));
    const closing=amount(ledger.balance);
    let loanAvailable=0,nonLoanAvailable=Math.max(0,opening),openingDeficit=Math.max(0,-opening),loanUsed=0,unfunded=0,loanCredits=0,otherCredits=0,totalDebits=0;
    const movements=[];
    for(const entry of rows){
      const credit=amount(entry.credit),debit=amount(entry.debit),isLoan=loanIds.has(text(entry.id));
      if(credit>0){
        let available=credit;
        if(openingDeficit>0){const covered=Math.min(openingDeficit,available);openingDeficit=amount(openingDeficit-covered);available=amount(available-covered);if(isLoan)loanUsed=amount(loanUsed+covered);}
        if(isLoan){loanCredits=amount(loanCredits+credit);loanAvailable=amount(loanAvailable+available);}else{otherCredits=amount(otherCredits+credit);nonLoanAvailable=amount(nonLoanAvailable+available);}
      }
      let loanFunded=0;
      if(debit>0){
        totalDebits=amount(totalDebits+debit);
        const fromOther=Math.min(nonLoanAvailable,debit);nonLoanAvailable=amount(nonLoanAvailable-fromOther);
        const afterOther=amount(debit-fromOther);loanFunded=Math.min(loanAvailable,afterOther);loanAvailable=amount(loanAvailable-loanFunded);loanUsed=amount(loanUsed+loanFunded);
        unfunded=amount(unfunded+Math.max(0,afterOther-loanFunded));
      }
      movements.push({id:text(entry.id),date:text(entry.date),reference:text(entry.reference||entry.id),description:text(entry.description),kind:text(entry.kind),entity:text(entry.entity),credit,debit,balance:Number.isFinite(Number(entry.balance))?amount(entry.balance):null,loanFunded:amount(loanFunded),purpose:purpose(entry,pool,businessIds,repaymentIds,loanIds),proof:entry.proof||'',reconciliation:entry.reconciliation||null});
    }
    const derivedClosing=amount(opening+loanCredits+otherCredits-totalDebits),difference=amount(derivedClosing-closing),loanRemaining=amount(Math.max(0,loanCredits-loanUsed));
    return{
      account:text(pool.account),owner:text(pool.owner),from:text(first.date),to:text(ledger.asOf||''),opening,loanCredits,otherCredits,totalDebits,closing,derivedClosing,difference,loanUsed,loanRemaining,unfunded,
      reconciled:ledger.reconciled===true,reconciledThrough:text(ledger.reconciledThrough),warnings:[...(ledger.recordWarnings||[]),...(ledger.reconciliationIssues||[])],movements
    };
  }

  return{build};
});
