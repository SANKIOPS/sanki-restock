const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
// Minimal DOM keeps tbody.rows live, as it is in the browser.
class Element{
 constructor(tag){this.tagName=tag;this.children=[];this.listeners={};this.classList={add(){}};this.attrs={};}
 append(...nodes){for(const node of nodes){node.parent=this;this.children.push(node);}}
 replaceChildren(...nodes){this.children=[];this.append(...nodes);}
 get rows(){return this.children.filter(c=>c.tagName==='tr');}
 setAttribute(k,v){this.attrs[k]=v;}
 addEventListener(k,fn){this.listeners[k]=fn;}
 dispatchEvent(e){this.listeners[e.type]?.(e);}
 querySelector(s){return this.querySelectorAll(s)[0]||null;}
 querySelectorAll(s){return this.children.flatMap(c=>[...(s==='button'&&c.tagName==='button'||s==='[aria-expanded]'&&c.attrs['aria-expanded']!==undefined?[c]:[]),...c.querySelectorAll(s)]);}
 closest(s){return this.tagName===s?this:this.parent?.closest(s);}
 after(node){const siblings=this.parent.children;node.parent=this.parent;siblings.splice(siblings.indexOf(this)+1,0,node);}
 remove(){this.parent.children.splice(this.parent.children.indexOf(this),1);}
}
for(const key of ['baseRent','expense','salary','profit'])test(`restores ${key} without shifting summary action bindings`,()=>{
 let saved=key;const root={SankiViewState:{get:()=>saved,set:(k,v)=>{saved=v;}}};
 const context={window:root,Node:Element,document:{createElement:t=>new Element(t),createTextNode:v=>Object.assign(new Element('#text'),{textContent:v})},CustomEvent:class{constructor(type){this.type=type;}},URLSearchParams,console};
 vm.runInNewContext(fs.readFileSync('public/samast-summary-inline.js','utf8'),context);
 const host=new Element('div'),report={samastProfit:{totals:{baseRent:1,expense:2,salary:3,profit:4},entries:[]}};
 assert.doesNotThrow(()=>root.SamastSummaryInline.render(host,report,async()=>({parties:[]})));
 const body=host.children[0].children[1],main=body.rows.filter(r=>r.children.length===2);
 assert.equal(main.length,4);assert.equal(body.rows.length,5);
 main[['baseRent','expense','salary','profit'].indexOf(key)].querySelector('button').onclick();
 assert.equal(body.rows.length,4);assert.equal(saved,null);
 for(const row of main){row.querySelector('button').onclick();assert.ok(row._detail);row.querySelector('button').onclick();assert.equal(row._detail,null);assert.equal(saved,null);}
});
