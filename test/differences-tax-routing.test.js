'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
class Element{constructor(tag){this.tag=tag;this.children=[];this.cells=[];}append(...x){this.children.push(...x);}replaceChildren(...x){this.children=x;}setAttribute(){}addEventListener(){}after(x){this.detail=x;}remove(){}}
test('clicking GST received difference expands only that tenant’s GST records and never opens the rent ledger',()=>{
 const host=new Element('div');let called;
 const context={$:()=>host,node:(tag,text)=>Object.assign(new Element(tag),{text}),money:String,button:(text,fn)=>({text,fn}),amount:(value,fn)=>({value,fn}),receiptAssignments(){},table:(h,headers,rows)=>{const body={rows:rows.map(row=>{const tr=new Element('tr');tr.cells=row.map(value=>{const cell=new Element('td');cell.append(value);return cell;});return tr;})};h.append(body);return body;},runningLedger(){throw Error('Wrong rent ledger');},panel(){},window:{VardhanTaxTabs:{gstPartyDifferences:(box,data,tenant)=>{called={box,data,tenant};}}}};
 vm.createContext(context);const s=fs.readFileSync('public/samast-tenant-ledgers.js','utf8');vm.runInContext(s.slice(s.indexOf('function differences(data){'),s.indexOf('\nfunction panel(')),context);
 const data={parties:[{tenant:'Amty Global',gstDifference:.09,outstandingBalance:0,tdsDifference:0}]};context.differences(data);const gst=host.children[3],tr=gst.children[1].children[0].rows[0];tr.cells[1].children[0].fn();assert.equal(called.tenant,'Amty Global');assert.equal(called.data,data);assert.ok(tr.detail);tr.cells[0].children[0].fn();assert.equal(tr._gstDetail,null);
});
